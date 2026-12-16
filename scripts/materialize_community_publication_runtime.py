#!/usr/bin/env python3
"""Materialize owner-only Web-R community publisher runtime inputs."""

from __future__ import annotations

import argparse
import ast
import base64
import binascii
import contextlib
import hashlib
import io
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import xml.etree.ElementTree as ET
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any


ENDPOINTS = ("s1r1", "s1r2", "s2r1", "s2r2")
CONFIGS_ENV = "WEBR_COMMUNITY_CLICKHOUSE_CONFIGS_B64"
INVENTORY_ENV = "WEBR_COMMUNITY_READER_INVENTORY_B64"
TOKENS_ENV = "WEBR_COMMUNITY_READER_TOKENS_B64"
MAX_BUNDLE_BYTES = 256 * 1024
INSTANCE_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
OWNER_INPUT_DIR = Path("/var/lib/webr-community-publication-inputs")
RUNNER_NAME = "webr-community-publisher-local"
DATA_REPOSITORY = "statground/Statground_Data_R-project"
PUBLISHER_USER = "webr_community_generation_publisher"
SQL_SHA = "6b3a70d95ab92e183762566818cf88cac5a08b2b"
SHA40 = re.compile(r"^[0-9a-f]{40}$")
SHA64 = re.compile(r"^[0-9a-f]{64}$")
OWNER_FILES = ("clickhouse-configs.json", "reader-inventory.json", "reader-tokens.json")
PRELEASE_BUNDLE_FILE = "prelease-runtime-proof.json"
NATIVE_CLIENT_ARCHIVE_SHA512 = "cdcb883b3ea3632434da3014bd8bca00a0ba1a5a50571fe14bddbf859ce31da3c43306e3bcee66185276cf8c05f4743730d2751dd6a86ac9ec6494d77f9cc0fb"
NATIVE_CLIENT_MEMBER = "clickhouse-common-static-26.1.2.11/usr/bin/clickhouse"
MAX_NATIVE_CLIENT_BYTES = 1024 * 1024 * 1024
GENERATION = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}")


class RuntimeInputError(RuntimeError):
    """A secret bundle or destination violates the runtime contract."""


def strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise RuntimeInputError("runtime bundle contains a duplicate JSON key")
        value[key] = item
    return value


def decode_bundle(name: str, raw: str) -> Any:
    if not raw:
        raise RuntimeInputError(f"{name} is required")
    try:
        decoded = base64.b64decode(raw, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise RuntimeInputError(f"{name} is not strict base64") from exc
    if not decoded or len(decoded) > MAX_BUNDLE_BYTES:
        raise RuntimeInputError(f"{name} has an invalid decoded size")
    try:
        return json.loads(decoded.decode("utf-8"), object_pairs_hook=strict_object)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise RuntimeInputError(f"{name} is not strict UTF-8 JSON") from exc


def checked_destination(runtime_dir: Path, runner_temp: Path) -> tuple[Path, Path]:
    runtime_dir = runtime_dir.absolute()
    runner_temp = runner_temp.resolve(strict=True)
    if not runner_temp.is_dir() or runtime_dir.parent.resolve(strict=True) != runner_temp:
        raise RuntimeInputError("runtime directory must be a direct child of RUNNER_TEMP")
    if runtime_dir.exists() or runtime_dir.is_symlink():
        raise RuntimeInputError("runtime directory already exists")
    return runtime_dir, runner_temp


def write_owner_only(path: Path, payload: bytes) -> None:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    descriptor = os.open(path, flags, 0o600)
    try:
        with os.fdopen(descriptor, "wb", closefd=False) as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        os.close(descriptor)
    os.chmod(path, 0o600)
    metadata = path.stat()
    if metadata.st_uid != os.geteuid() or stat.S_IMODE(metadata.st_mode) != 0o600:
        raise RuntimeInputError("runtime secret file is not owner-only")


def validate_xml_configs(value: Any) -> dict[str, str]:
    if not isinstance(value, dict) or set(value) != set(ENDPOINTS):
        raise RuntimeInputError("ClickHouse config bundle must contain exactly four named endpoints")
    configs: dict[str, str] = {}
    for endpoint in ENDPOINTS:
        xml = value[endpoint]
        if not isinstance(xml, str) or not xml.strip() or len(xml.encode("utf-8")) > 64 * 1024:
            raise RuntimeInputError("ClickHouse endpoint config has an invalid shape")
        lowered = xml.lower()
        if "<!doctype" in lowered or "<!entity" in lowered:
            raise RuntimeInputError("ClickHouse endpoint config contains forbidden XML declarations")
        try:
            root = ET.fromstring(xml)
        except ET.ParseError as exc:
            raise RuntimeInputError("ClickHouse endpoint config is invalid XML") from exc
        # The versioned SQL owner emits <config>; existing inputs use <clickhouse>.
        if root.tag not in ("config", "clickhouse"):
            raise RuntimeInputError("ClickHouse endpoint config root must be config or clickhouse")
        configs[endpoint] = xml
    return configs


def validate_bundles(configs_bundle: Any, inventory_bundle: Any, tokens_bundle: Any) -> tuple[dict[str, str], list[dict[str, Any]]]:
    configs = validate_xml_configs(configs_bundle)
    if (
        not isinstance(inventory_bundle, dict)
        or set(inventory_bundle) != {"schema", "reader_inventory_revision", "readers"}
        or inventory_bundle.get("schema") != "web-r.community.reader-inventory.v1"
        or isinstance(inventory_bundle.get("reader_inventory_revision"), bool)
        or not isinstance(inventory_bundle.get("reader_inventory_revision"), int)
        or inventory_bundle["reader_inventory_revision"] <= 0
        or not isinstance(inventory_bundle.get("readers"), list)
        or not inventory_bundle["readers"]
    ):
        raise RuntimeInputError("reader inventory bundle has an unexpected shape")
    if not isinstance(tokens_bundle, dict):
        raise RuntimeInputError("reader token bundle must be an object")

    readers: list[dict[str, Any]] = []
    instance_ids: set[str] = set()
    for raw in inventory_bundle["readers"]:
        expected = {"app_service", "instance_id", "inventory_endpoint", "url"}
        if not isinstance(raw, dict) or set(raw) != expected:
            raise RuntimeInputError("reader inventory entry has an unexpected shape")
        instance = raw.get("instance_id")
        if (
            raw.get("app_service") != "web-r"
            or not isinstance(instance, str)
            or not INSTANCE_RE.fullmatch(instance)
            or instance in instance_ids
        ):
            raise RuntimeInputError("reader inventory contains an invalid or duplicate instance")
        instance_ids.add(instance)
        readers.append(dict(raw))
    if set(tokens_bundle) != instance_ids:
        raise RuntimeInputError("reader token bundle identities differ from the inventory")
    for token in tokens_bundle.values():
        if not isinstance(token, str) or not token or len(token) > 4096 or "\n" in token or "\r" in token:
            raise RuntimeInputError("reader token bundle contains an invalid token")
    return configs, readers


def private_owner_directory(path: Path) -> os.stat_result:
    metadata = path.lstat()
    if not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.geteuid() or stat.S_IMODE(metadata.st_mode) != 0o700:
        raise RuntimeInputError("owner input directory identity or mode differs")
    for parent in path.parents:
        entry = parent.lstat()
        if not stat.S_ISDIR(entry.st_mode) or entry.st_uid not in (0, os.geteuid()) or stat.S_IMODE(entry.st_mode) & 0o022:
            raise RuntimeInputError("owner input parent is not trusted")
    return metadata


def private_owner_bytes(path: Path, limit: int) -> bytes:
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(descriptor)
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid() or before.st_nlink != 1 or
                stat.S_IMODE(before.st_mode) != 0o600 or not 0 < before.st_size <= limit):
            raise RuntimeInputError("owner input file identity, mode or size differs")
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            body = stream.read(limit + 1)
        after = os.fstat(descriptor)
        current = path.lstat()
        identity = lambda entry: (entry.st_dev, entry.st_ino, entry.st_uid, entry.st_mode, entry.st_nlink,
                                  entry.st_size, entry.st_mtime_ns, entry.st_ctime_ns)
        if identity(before) != identity(after) or identity(before) != identity(current) or len(body) != before.st_size:
            raise RuntimeInputError("owner input file changed during validation")
        return body
    finally:
        os.close(descriptor)


def private_json(body: bytes) -> Any:
    try:
        return json.loads(body.decode("utf-8"), object_pairs_hook=strict_object)
    except (UnicodeError, ValueError):
        raise RuntimeInputError("owner input JSON is invalid") from None


def prelease_source_selection(source_sha: str | None = None) -> dict:
    selected = workflow_source_selection() if source_sha is None else committed_source_selection(source_sha)
    if selected is None:
        raise RuntimeInputError("public runtime qualification source is unbound or invalid")
    return selected


def workflow_source_selection() -> dict | None:
    return committed_source_selection(os.environ.get("GITHUB_SHA", ""))


def committed_source_selection(source_sha: str) -> dict | None:
    """Read literal source operands without executing an imported selector.

    None preserves the original workflow. Every selector must be a clean,
    tracked file in the exact executing Data commit; the owner reviewed ancestor
    remains a separate, unchanged provenance check.
    """
    import webr_community_prelease_runtime_proof as proof
    source_root = Path(__file__).resolve().parents[1]
    name = "scripts/webr_community_prelease_selection.py"
    path = source_root / name
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(stream.fileno())
        body = stream.read(65537)
        after = os.fstat(stream.fileno())
    if (path.resolve() != path or not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or
            stable_fields(before) != stable_fields(after) or stable_fields(before) != stable_fields(path.lstat()) or
            not 0 < len(body) == before.st_size <= 65536):
        raise RuntimeInputError("public qualification selector source changed")
    try:
        nodes = ast.parse(body.decode("utf-8"), filename=str(path)).body
        if nodes and isinstance(nodes[0], ast.Expr) and isinstance(nodes[0].value, ast.Constant) and isinstance(nodes[0].value.value, str):
            nodes = nodes[1:]
        if (len(nodes) != 1 or not isinstance(nodes[0], ast.Assign) or len(nodes[0].targets) != 1 or
                not isinstance(nodes[0].targets[0], ast.Name) or nodes[0].targets[0].id != "PRELEASE_RUNTIME_SOURCE_SELECTION"):
            raise ValueError("selector must contain one literal")
        selected = ast.literal_eval(nodes[0].value)
        if selected is not None:
            selected = proof.validate_source_selection(selected)
    except (UnicodeError, SyntaxError, ValueError, TypeError):
        raise RuntimeInputError("public runtime qualification source is unbound or invalid") from None
    if source_sha and not SHA40.fullmatch(source_sha) or selected is not None and not source_sha:
        raise RuntimeInputError("public qualification executing source is unavailable")
    try:
        def git(*arguments: str) -> bytes:
            result = subprocess.run(["git", "-C", str(source_root), *arguments], capture_output=True, timeout=5,
                                    env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"})
            if result.returncode != 0 or len(result.stdout) > 65536 or len(result.stderr) > 65536:
                raise RuntimeInputError("public qualification selector provenance differs")
            return result.stdout
        current_sha = git("rev-parse", "HEAD").decode("ascii").strip()
        if (not SHA40.fullmatch(current_sha) or source_sha and current_sha != source_sha or
                git("ls-files", "--error-unmatch", "--", name).decode("utf-8").strip() != name or
                git("status", "--porcelain=v1", "--untracked-files=no", "--", name) or
                git("show", current_sha + ":" + name) != body or
                stable_fields(before) != stable_fields(path.lstat())):
            raise RuntimeInputError("public qualification selector differs from current committed source")
        if selected is not None:
            ancestor = selected["source_binding"]["data_source_sha"]
            git("merge-base", "--is-ancestor", ancestor, current_sha)
            if ancestor == current_sha or git("diff", "--name-only", ancestor, current_sha).decode("utf-8").splitlines() != [name]:
                raise RuntimeInputError("public qualification child must change only the source selector")
    except (OSError, subprocess.SubprocessError, UnicodeError):
        raise RuntimeInputError("public qualification selector provenance unavailable") from None
    return selected


def invoke_prelease_publisher(argv: list[str]) -> int:
    """Fixed Data-owned entry; expected operands are source trust, not caller authentication."""
    selected = prelease_source_selection()  # Refuse None before owner/bundle/SQL IO.
    if (type(argv) is not list or not argv or argv[0] not in {"preflight", "publish"} or
            not all(type(arg) is str and len(arg) <= 8192 for arg in argv) or len(argv) > 128 or
            any(arg == "--prelease-runtime-proof-bundle" or arg.startswith("--prelease-runtime-proof-bundle=") for arg in argv)):
        raise RuntimeInputError("source-qualified publisher arguments differ")
    environment = dict(os.environ)
    source_sha = environment.get("GITHUB_SHA", "")
    owned = input_bundles(environment, OWNER_INPUT_DIR, source_sha, SQL_SHA,
                          prelease_runtime_proof_bundle=OWNER_INPUT_DIR / PRELEASE_BUNDLE_FILE)
    try:
        inventory_index = argv.index("--reader-inventory")
        inventory_path = Path(argv[inventory_index + 1])
    except (ValueError, IndexError):
        raise RuntimeInputError("source-qualified publisher inventory is unavailable") from None
    runtime = inventory_path.parent
    if (not inventory_path.is_absolute() or inventory_path.resolve() != inventory_path or
            inventory_path.name != "reader-inventory.json" or
            runtime.parent != Path(environment.get("RUNNER_TEMP", "")).resolve() or
            not runtime.is_dir() or stat.S_IMODE(runtime.lstat().st_mode) != 0o700 or runtime.lstat().st_uid != os.geteuid()):
        raise RuntimeInputError("source-qualified publisher runtime differs")
    public_path = runtime / PRELEASE_BUNDLE_FILE
    if public_owner_bytes(public_path) != owned[3] or prelease_source_selection() != selected:
        raise RuntimeInputError("source-qualified publisher bundle changed")
    def publish(*, expected_parent_authority_sha256=None):
        return invoke_checked_sql_publisher(
            [*argv, "--prelease-runtime-proof-bundle", str(public_path)],
            recheck=lambda: prelease_source_selection() == selected, prelease_selection=selected,
            expected_parent_authority_sha256=expected_parent_authority_sha256,
        )

    if argv[0] == "preflight":
        return publish()
    from verify_community_editorial_release import run_signed_publication

    return run_signed_publication(runtime, argv, publish, source_sha=source_sha,
                                  bundle_sha256=selected["bundle_sha256"])


def invoke_checked_sql_publisher(
    argv: list[str], *, recheck: Callable[[], bool], prelease_selection: dict | None = None,
    expected_parent_authority_sha256: str | None = None,
) -> int:
    source_root = Path(__file__).resolve().parents[1]
    sql_root = source_root / "statground-sql"
    directory = sql_root / "docker-compose/50005_Clickhouse_Statground"
    names = ("webr_community_prelease_runtime_proof", "webr_community_prelease_artifacts",
             "webr_community_generation_publisher")
    bodies = {}
    metadata = {}
    try:
        head = subprocess.check_output(["git", "-C", str(sql_root), "rev-parse", "HEAD"],
                                       stderr=subprocess.DEVNULL, timeout=5).decode("ascii").strip()
        if sql_root.resolve() != sql_root or head != SQL_SHA:
            raise RuntimeInputError("source-qualified SQL checkout differs")
        for name in names:
            path = directory / (name + ".py")
            before = path.lstat()
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
            with os.fdopen(fd, "rb") as stream:
                body = stream.read(262145)
                after = os.fstat(stream.fileno())
            committed = subprocess.check_output(["git", "-C", str(sql_root), "show",
                SQL_SHA + ":docker-compose/50005_Clickhouse_Statground/" + name + ".py"],
                stderr=subprocess.DEVNULL, timeout=5)
            if (path.resolve() != path or not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or
                    stable_fields(before) != stable_fields(after) or stable_fields(before) != stable_fields(path.lstat()) or
                    not 0 < len(body) == before.st_size <= 262144 or body != committed):
                raise RuntimeInputError("source-qualified SQL source changed")
            bodies[name], metadata[name] = body, stable_fields(before)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        raise RuntimeInputError("source-qualified SQL source unavailable") from None
    import types
    previous = {name: sys.modules.get(name) for name in names}
    previous_path = list(sys.path)
    try:
        sys.path.insert(0, str(directory))
        for name in names:
            module = types.ModuleType(name)
            module.__file__ = str(directory / (name + ".py"))
            sys.modules[name] = module
            exec(compile(bodies[name], module.__file__, "exec", dont_inherit=True), vars(module))
        options = {"prelease_source_selection": prelease_selection}
        if expected_parent_authority_sha256 is not None:
            options["expected_parent_authority_sha256"] = expected_parent_authority_sha256
        result = sys.modules[names[-1]].main(argv, **options)
        if (not recheck() or any(
                stable_fields((directory / (name + ".py")).lstat()) != metadata[name] for name in names)):
            raise RuntimeInputError("source-qualified publisher source custody changed")
        return result
    finally:
        sys.path[:] = previous_path
        for name in names:
            if previous[name] is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = previous[name]


def invoke_source_selected_publisher(argv: list[str]) -> int:
    """The fixed workflow has both branches before its bytes are qualified."""
    if workflow_source_selection() is not None:
        return invoke_prelease_publisher(argv)
    publisher = Path(__file__).resolve().parents[1] / "statground-sql/docker-compose/50005_Clickhouse_Statground/webr_community_generation_publisher.py"
    os.execv(sys.executable, [sys.executable, str(publisher), *argv])
    raise RuntimeInputError("legacy publisher did not execute")


def invoke_source_selected_preflight(argv: list[str]) -> int:
    if argv[:1] != ["preflight"]:
        raise RuntimeInputError("source-qualified preflight arguments differ")
    return invoke_source_selected_publisher(argv)


def install_native_preflight_client(archive: Path, target: Path) -> None:
    """Extract just the verified workflow client into the private runtime."""
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
    with os.fdopen(os.open(archive, flags), "rb") as source:
        original = os.fstat(source.fileno())
        if (not archive.is_absolute() or archive.resolve() != archive or not stat.S_ISREG(original.st_mode) or
                original.st_uid != os.geteuid() or original.st_mode & 0o022 or
                not 0 < original.st_size <= MAX_NATIVE_CLIENT_BYTES):
            raise RuntimeInputError("native preflight client package differs")
        checksum = hashlib.sha512()
        remaining = original.st_size
        while remaining:
            block = source.read(min(remaining, 1024 * 1024))
            if not block:
                raise RuntimeInputError("native preflight client package changed")
            checksum.update(block)
            remaining -= len(block)
        if checksum.hexdigest() != NATIVE_CLIENT_ARCHIVE_SHA512:
            raise RuntimeInputError("native preflight client package differs")
        source.seek(0)
        with tarfile.open(fileobj=source, mode="r|gz") as package:
            member = next((entry for entry in package if entry.name.removeprefix("./") == NATIVE_CLIENT_MEMBER), None)
            if member is None or not member.isfile() or not 0 < member.size <= MAX_NATIVE_CLIENT_BYTES:
                raise RuntimeInputError("native preflight client member differs")
            with package.extractfile(member) as binary, target.open("xb") as destination:
                shutil.copyfileobj(binary, destination, 1024 * 1024)
        if (target.stat().st_size != member.size or stable_fields(original) != stable_fields(os.fstat(source.fileno())) or
                stable_fields(original) != stable_fields(archive.lstat())):
            raise RuntimeInputError("native preflight client package changed")
    target.chmod(0o700)


def native_runtime_parent(path: Path) -> Path:
    try:
        if path != path.resolve(strict=True):
            raise RuntimeInputError("native owner runtime parent is not canonical")
        private_owner_directory(path)
    except OSError:
        raise RuntimeInputError("native owner runtime parent is unavailable") from None
    return path


def native_preflight(args: argparse.Namespace) -> dict:
    if (not GENERATION.fullmatch(args.generation) or not GENERATION.fullmatch(args.expected_parent_generation) or
            not SHA40.fullmatch(args.cdn_commit) or not SHA64.fullmatch(args.cdn_proof_sha256)):
        raise RuntimeInputError("native preflight candidate identity differs")
    selected = prelease_source_selection(args.source_sha)
    configs, inventory, tokens, bundle = native_owner_input_bundles(args.source_sha, SQL_SHA)
    proof = private_owner_bytes(args.cdn_proof, MAX_BUNDLE_BYTES)
    if hashlib.sha256(proof).hexdigest() != args.cdn_proof_sha256:
        raise RuntimeInputError("native preflight CDN proof differs")
    parent = native_runtime_parent(args.runner_temp)
    with TemporaryDirectory(prefix="community-preflight-", dir=parent) as scratch:
        root = Path(scratch)
        runtime = root / "inputs"
        materialize(runtime, root, configs, inventory, tokens, prelease_runtime_proof=bundle,
                    native_source_sha=args.source_sha)
        proof_path = runtime / "generation-proof.json"
        write_owner_only(proof_path, proof)
        client = runtime / "clickhouse-client"
        install_native_preflight_client(args.client_archive, client)
        cdn_base = f"https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@{args.cdn_commit}"
        argv = ["preflight", "--generation", args.generation, "--cdn-proof", str(proof_path),
                "--cdn-base-url", cdn_base, "--reader-inventory", str(runtime / "reader-inventory.json"),
                "--prelease-runtime-proof-bundle", str(runtime / PRELEASE_BUNDLE_FILE),
                "--clickhouse-client", str(client)]
        for name in ENDPOINTS:
            argv.extend(("--endpoint", f"{name}={runtime / 'endpoints' / (name + '.xml')}"))
        with contextlib.redirect_stdout(io.StringIO()) as response, contextlib.redirect_stderr(io.StringIO()) as errors:
            status = invoke_checked_sql_publisher(argv, recheck=lambda: prelease_source_selection(args.source_sha) == selected,
                                                  prelease_selection=selected)
        if status != 0:
            # The native CLI reports only a known public diagnostic from its
            # bound publisher. Other subprocess output stays on the inside.
            epoch_error = "qualified reader epochs differ during preflight"
            diagnostic = json.dumps({"error": epoch_error, "status": "blocked"}, sort_keys=True)
            if diagnostic in errors.getvalue().splitlines():
                raise RuntimeInputError(epoch_error)
            raise RuntimeInputError("native preflight candidate or reader verification failed")
        report = private_json(response.getvalue().encode("utf-8"))
        if (not isinstance(report, dict) or report.get("status") != "preflight_pass" or
                report.get("generation") != args.generation or report.get("current_generation") != args.expected_parent_generation or
                report.get("prelease_runtime_bundle_sha256") != selected["bundle_sha256"] or
                report.get("orphan_bootstrap_ready") is not False or
                type(report.get("reader_count")) is not int or report["reader_count"] != len(inventory["readers"])):
            raise RuntimeInputError("native preflight receipt or serving parent differs")
    return {"status": "preflight_pass", "source_sha": args.source_sha, "sql_sha": SQL_SHA, "bundle_sha256": selected["bundle_sha256"],
            "generation": args.generation, "current_generation": args.expected_parent_generation,
            "cdn_commit": args.cdn_commit, "cdn_proof_sha256": args.cdn_proof_sha256, "reader_count": report["reader_count"]}


def native_preflight_main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="materialize_community_publication_runtime.py native-preflight")
    parser.add_argument("--source-sha", required=True)
    parser.add_argument("--runner-temp", required=True, type=Path)
    parser.add_argument("--generation", required=True)
    parser.add_argument("--expected-parent-generation", required=True)
    parser.add_argument("--cdn-commit", required=True)
    parser.add_argument("--cdn-proof", required=True, type=Path)
    parser.add_argument("--cdn-proof-sha256", required=True)
    parser.add_argument("--client-archive", required=True, type=Path)
    try:
        result = native_preflight(parser.parse_args(argv))
    except (OSError, KeyError, tarfile.TarError, EOFError):
        return report_blocked("native preflight runtime inputs unavailable")
    except RuntimeInputError as exc:
        return report_blocked(str(exc))
    print(json.dumps(result, sort_keys=True))
    return 0


def stable_fields(entry: os.stat_result) -> tuple:
    return tuple(getattr(entry, name) for name in ("st_dev", "st_ino", "st_mode", "st_uid", "st_gid", "st_nlink",
                                                    "st_size", "st_mtime_ns", "st_ctime_ns"))


def checked_prelease_parser_source(source_root: Path, source_sha: str) -> None:
    """The imported trust selector must be the fixed selected-commit source."""
    import webr_community_prelease_runtime_proof as proof
    name = "scripts/webr_community_prelease_runtime_proof.py"
    path = source_root / name
    if path.resolve() != path or Path(proof.__file__).resolve() != path:
        raise RuntimeInputError("public qualification parser source path differs")
    before = path.lstat()
    current = path.read_bytes()
    after = path.lstat()
    committed = subprocess.check_output(["git", "-C", str(source_root), "show", source_sha + ":" + name],
                                        stderr=subprocess.DEVNULL, timeout=5)
    if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or not 0 < len(current) == before.st_size <= 512 * 1024 or
            stable_fields(before) != stable_fields(after) or current != committed):
        raise RuntimeInputError("public qualification parser differs from committed source")


def public_owner_bytes(path: Path) -> bytes:
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(descriptor)
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid() or before.st_nlink != 1 or
                stat.S_IMODE(before.st_mode) != 0o600 or not 0 < before.st_size <= 65536):
            raise RuntimeInputError("public qualification file identity, mode or size differs")
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            body = stream.read(65537)
        if stable_fields(before) != stable_fields(os.fstat(descriptor)) or stable_fields(before) != stable_fields(path.lstat()) or len(body) != before.st_size:
            raise RuntimeInputError("public qualification changed during validation")
        return body
    finally:
        os.close(descriptor)


def validate_prelease_bundle(body: bytes, inventory: dict, selected: dict) -> dict:
    import webr_community_prelease_runtime_proof as proof
    normalized = {"schema": inventory["schema"], "reader_inventory_revision": inventory["reader_inventory_revision"],
                  "readers": [{key: row[key] for key in ("app_service", "instance_id", "inventory_endpoint")}
                              for row in inventory["readers"]]}
    try:
        return proof.validate_runtime_proof_bundle(body, expected_selection=selected, inventory=normalized)
    except ValueError:
        raise RuntimeInputError("public runtime qualification differs from source and inventory") from None


def owner_prelease_bundle(owner_dir: Path, manifest: dict, selected: dict) -> bytes:
    import webr_community_prelease_runtime_proof as proof
    metadata = manifest.get("prelease_runtime_proof")
    if (type(metadata) is not dict or set(metadata) != {"bundle_file", "bundle_sha256", "qualification_contract", "qualification_contract_sha256"} or
            metadata["bundle_file"] != PRELEASE_BUNDLE_FILE or metadata["bundle_sha256"] != selected["bundle_sha256"] or
            metadata["qualification_contract"] != selected["qualification_contract"] or
            metadata["qualification_contract_sha256"] != proof.canonical_sha256(selected["qualification_contract"])):
        raise RuntimeInputError("owner public qualification source pins differ")
    binding = {"data_source_sha": manifest["source_sha"], "sql_commit_sha": manifest["sql_commit_sha"],
               "workflow_sha256": manifest["workflow_sha256"], "materializer_sha256": manifest["materializer_sha256"]}
    if selected["source_binding"] != binding:
        raise RuntimeInputError("owner public qualification source provenance differs")
    return public_owner_bytes(owner_dir / PRELEASE_BUNDLE_FILE)


def owner_input_bundles(owner_dir: Path, source_sha: str, sql_sha: str, environment: dict[str, str],
                        *, prelease_runtime_proof: bool = False) -> tuple[Any, ...]:
    """Persistent inputs remain readable to the existing runner owner outside jobs.

    Environment/Git checks prove consistency, not protected-job authentication.
    """
    if (environment.get("RUNNER_NAME") != RUNNER_NAME or environment.get("RUNNER_ENVIRONMENT") != "self-hosted" or
            environment.get("GITHUB_REPOSITORY") != DATA_REPOSITORY or environment.get("GITHUB_SHA") != source_sha):
        raise RuntimeInputError("owner input runner or source context differs")
    selector = prelease_source_selection if prelease_runtime_proof else None
    return _sealed_owner_inputs(owner_dir, source_sha, sql_sha, selector)


def native_owner_input_bundles(source_sha: str, sql_sha: str) -> tuple[Any, ...]:
    """Load the same sealed, source-qualified inputs under the server owner."""
    def selection() -> dict:
        return prelease_source_selection(source_sha)

    try:
        return _sealed_owner_inputs(OWNER_INPUT_DIR, source_sha, sql_sha, selection, native=True)
    except (OSError, KeyError):
        raise RuntimeInputError("native owner publication qualification unavailable; private details withheld") from None


def _sealed_owner_inputs(
    owner_dir: Path, source_sha: str, sql_sha: str,
    select_source: Callable[[], dict] | None, *, native: bool = False,
) -> tuple[Any, ...]:
    if (owner_dir != OWNER_INPUT_DIR or os.geteuid() == 0 or
            not SHA40.fullmatch(source_sha) or sql_sha != SQL_SHA):
        raise RuntimeInputError("owner input identity or source context differs")
    selected = select_source() if select_source is not None else None
    prelease_runtime_proof = selected is not None
    source_root = Path(__file__).resolve().parents[1]
    try:
        actual_source = subprocess.check_output(["git", "-C", str(source_root), "rev-parse", "HEAD"],
                                                stderr=subprocess.DEVNULL, timeout=5).decode().strip()
        if native:
            origin = subprocess.check_output(["git", "-C", str(source_root), "remote", "get-url", "origin"],
                                             stderr=subprocess.DEVNULL, timeout=5).decode().strip()
            if origin not in (f"git@github.com:{DATA_REPOSITORY}.git", f"https://github.com/{DATA_REPOSITORY}.git"):
                raise RuntimeInputError("native owner repository identity differs")
        source_hashes = {}
        for name in ("scripts/materialize_community_publication_runtime.py", ".github/workflows/r-project-all.yml"):
            committed = subprocess.check_output(["git", "-C", str(source_root), "show", source_sha + ":" + name],
                                                stderr=subprocess.DEVNULL, timeout=5)
            current = (source_root / name).read_bytes()
            if len(committed) > 512 * 1024 or current != committed:
                raise RuntimeInputError("owner input consumer differs from committed source")
            source_hashes[name] = hashlib.sha256(committed).hexdigest()
        if prelease_runtime_proof:
            checked_prelease_parser_source(source_root, source_sha)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        raise RuntimeInputError("owner input source identity unavailable") from None
    if actual_source != source_sha:
        raise RuntimeInputError("owner input source identity differs")
    before = private_owner_directory(owner_dir)
    with os.scandir(owner_dir) as entries:
        names = set()
        for entry in entries:
            names.add(entry.name)
            if len(names) > (5 if prelease_runtime_proof else 4):
                raise RuntimeInputError("owner input directory has unexpected entries")
    required_names = {"manifest.json", *OWNER_FILES}
    if prelease_runtime_proof:
        required_names.add(PRELEASE_BUNDLE_FILE)
    if names != required_names:
        raise RuntimeInputError("owner input directory has unexpected entries")
    manifest = private_json(private_owner_bytes(owner_dir / "manifest.json", 16 * 1024))
    expected = {"schema", "source_sha", "sql_commit_sha", "workflow_sha256", "materializer_sha256",
                "runner_name", "reader_inventory_revision", "files"}
    if prelease_runtime_proof:
        expected.add("prelease_runtime_proof")
    if (not isinstance(manifest, dict) or set(manifest) != expected or
            manifest.get("schema") != ("web-r.community.owner-inputs.v2" if prelease_runtime_proof else "web-r.community.owner-inputs.v1") or
            not isinstance(manifest.get("source_sha"), str) or not SHA40.fullmatch(manifest["source_sha"]) or
            manifest.get("sql_commit_sha") != sql_sha or
            manifest.get("runner_name") != RUNNER_NAME or
            manifest.get("materializer_sha256") != source_hashes["scripts/materialize_community_publication_runtime.py"] or
            manifest.get("workflow_sha256") != source_hashes[".github/workflows/r-project-all.yml"] or
            type(manifest.get("reader_inventory_revision")) is not int or manifest["reader_inventory_revision"] <= 0 or
            not isinstance(manifest.get("files"), dict) or set(manifest["files"]) != set(OWNER_FILES) or
            not all(isinstance(value, str) and SHA64.fullmatch(value) for value in manifest["files"].values())):
        raise RuntimeInputError("owner input manifest identity or schema differs")
    public_body = None
    if prelease_runtime_proof:
        public_body = owner_prelease_bundle(owner_dir, manifest, selected)
    try:
        ancestry = subprocess.run(["git", "-C", str(source_root), "merge-base", "--is-ancestor",
                                   manifest["source_sha"], source_sha], stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, timeout=5, check=False)
        if ancestry.returncode != 0:
            raise RuntimeInputError("owner input reviewed source is not an ancestor")
        for name in source_hashes:
            reviewed = subprocess.check_output(["git", "-C", str(source_root), "show", manifest["source_sha"] + ":" + name],
                                               stderr=subprocess.DEVNULL, timeout=5)
            if len(reviewed) > 512 * 1024 or hashlib.sha256(reviewed).hexdigest() != source_hashes[name]:
                raise RuntimeInputError("owner input consumers changed since reviewed source")
    except (OSError, subprocess.SubprocessError):
        raise RuntimeInputError("owner input reviewed source unavailable") from None
    bundles = []
    for filename in OWNER_FILES:
        body = private_owner_bytes(owner_dir / filename, MAX_BUNDLE_BYTES)
        if hashlib.sha256(body).hexdigest() != manifest["files"][filename]:
            raise RuntimeInputError("owner input bytes differ from reviewed manifest")
        bundles.append(private_json(body))
    after = private_owner_directory(owner_dir)
    if (before.st_dev, before.st_ino, before.st_mtime_ns, before.st_ctime_ns) != (after.st_dev, after.st_ino, after.st_mtime_ns, after.st_ctime_ns):
        raise RuntimeInputError("owner input directory changed during validation")
    validate_bundles(*bundles)
    for xml in bundles[0].values():
        root = ET.fromstring(xml)
        users = root.findall(".//user")
        if len(users) != 1 or root.find("user") is not users[0] or users[0].text != PUBLISHER_USER:
            raise RuntimeInputError("owner input publisher principal differs")
    if bundles[1]["reader_inventory_revision"] != manifest["reader_inventory_revision"]:
        raise RuntimeInputError("owner input reader revision differs")
    if prelease_runtime_proof:
        validate_prelease_bundle(public_body, bundles[1], selected)
        if stable_fields(before) != stable_fields(after) or select_source() != selected:
            raise RuntimeInputError("owner public qualification custody differs")
        return (*bundles, public_body)
    return tuple(bundles)


def input_bundles(environment: dict[str, str], owner_dir: Path | None, source_sha: str, sql_sha: str,
                  *, prelease_runtime_proof_bundle: Path | None = None) -> tuple[Any, ...]:
    if prelease_runtime_proof_bundle is not None:
        prelease_source_selection()  # Unbound source refuses before owner/bundle IO.
        if owner_dir != OWNER_INPUT_DIR or prelease_runtime_proof_bundle != owner_dir / PRELEASE_BUNDLE_FILE:
            raise RuntimeInputError("public qualification must use the fixed owner bundle")
    names = (CONFIGS_ENV, INVENTORY_ENV, TOKENS_ENV)
    present = [bool(environment.get(name, "")) for name in names]
    if prelease_runtime_proof_bundle is not None:
        if any(present) and not all(present):
            raise RuntimeInputError("protected publication inputs must be all present or all absent")
        try:
            owned = owner_input_bundles(owner_dir, source_sha, sql_sha, environment, prelease_runtime_proof=True)
        except (OSError, KeyError):
            raise RuntimeInputError("owner publication qualification unavailable; private details withheld") from None
        if all(present) and tuple(decode_bundle(name, environment[name]) for name in names) != owned[:3]:
            raise RuntimeInputError("protected and owner publication inputs differ")
        return owned
    if all(present):
        return tuple(decode_bundle(name, environment[name]) for name in names)
    if any(present):
        raise RuntimeInputError("protected publication inputs must be all present or all absent")
    if owner_dir is None:
        raise RuntimeInputError("protected publication inputs are required")
    try:
        return owner_input_bundles(owner_dir, source_sha, sql_sha, environment)
    except (OSError, KeyError):
        raise RuntimeInputError("owner publication inputs unavailable; private details withheld") from None


def materialize(
    runtime_dir: Path,
    runner_temp: Path,
    configs_bundle: Any,
    inventory_bundle: Any,
    tokens_bundle: Any,
    *, prelease_runtime_proof: bytes | None = None, native_source_sha: str | None = None,
) -> dict[str, int | str]:
    if native_source_sha is not None and prelease_runtime_proof is None:
        raise RuntimeInputError("native owner runtime requires a qualified prelease bundle")
    selected = prelease_source_selection(native_source_sha) if prelease_runtime_proof is not None else None
    runtime_dir, _ = checked_destination(runtime_dir, runner_temp)
    configs, readers = validate_bundles(configs_bundle, inventory_bundle, tokens_bundle)
    if prelease_runtime_proof is not None:
        validate_prelease_bundle(prelease_runtime_proof, inventory_bundle, selected)

    old_umask = os.umask(0o077)
    try:
        runtime_dir.mkdir(mode=0o700)
        endpoints_dir = runtime_dir / "endpoints"
        tokens_dir = runtime_dir / "reader-tokens"
        endpoints_dir.mkdir(mode=0o700)
        tokens_dir.mkdir(mode=0o700)
        for endpoint, xml in configs.items():
            write_owner_only(endpoints_dir / f"{endpoint}.xml", xml.encode("utf-8"))
        for reader in readers:
            instance = str(reader["instance_id"])
            token_name = hashlib.sha256(instance.encode("utf-8")).hexdigest() + ".token"
            token_path = tokens_dir / token_name
            write_owner_only(token_path, str(tokens_bundle[instance]).encode("utf-8"))
            reader["token_file"] = str(token_path.absolute())
        inventory = {
            "schema": inventory_bundle["schema"],
            "reader_inventory_revision": inventory_bundle["reader_inventory_revision"],
            "readers": readers,
        }
        write_owner_only(
            runtime_dir / "reader-inventory.json",
            (json.dumps(inventory, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8"),
        )
        if prelease_runtime_proof is not None:
            path = runtime_dir / PRELEASE_BUNDLE_FILE
            write_owner_only(path, prelease_runtime_proof)
            if public_owner_bytes(path) != prelease_runtime_proof:
                raise RuntimeInputError("runtime public qualification changed")
            descriptor = os.open(runtime_dir, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
    finally:
        os.umask(old_umask)
    for directory in (runtime_dir, runtime_dir / "endpoints", runtime_dir / "reader-tokens"):
        os.chmod(directory, 0o700)
        if stat.S_IMODE(directory.stat().st_mode) != 0o700:
            raise RuntimeInputError("runtime secret directory is not owner-only")
    return {
        "status": "materialized",
        "endpoint_count": len(configs),
        "reader_count": len(readers),
        "reader_inventory_revision": inventory_bundle["reader_inventory_revision"],
    }


def report_blocked(error: str) -> int:
    print(json.dumps({"status": "blocked", "error": error}, sort_keys=True), file=sys.stderr)
    return 2


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["native-preflight"]:
        return native_preflight_main(argv[1:])
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-dir", type=Path)
    parser.add_argument("--runner-temp", type=Path)
    parser.add_argument("--validate-inputs", action="store_true")
    parser.add_argument("--native-owner", action="store_true", help="use the sealed inputs on the owner server")
    parser.add_argument("--owner-input-dir", type=Path)
    parser.add_argument("--source-sha", default="")
    parser.add_argument("--sql-sha", default="")
    parser.add_argument("--prelease-runtime-proof-bundle", type=Path)
    args = parser.parse_args(argv)
    try:
        public_bundle = args.prelease_runtime_proof_bundle
        native_source_sha = args.source_sha if args.native_owner else None
        if args.native_owner:
            public_bundle_path = OWNER_INPUT_DIR / PRELEASE_BUNDLE_FILE
            if args.owner_input_dir not in (None, OWNER_INPUT_DIR) or public_bundle not in (None, public_bundle_path):
                raise RuntimeInputError("native owner publication requires the fixed owner bundle")
            selected = prelease_source_selection(native_source_sha)
            public_bundle = public_bundle_path
            loaded = native_owner_input_bundles(args.source_sha, args.sql_sha)
        else:
            selected = workflow_source_selection()
            if selected is not None:
                expected_bundle = OWNER_INPUT_DIR / PRELEASE_BUNDLE_FILE
                if args.owner_input_dir != OWNER_INPUT_DIR or public_bundle not in (None, expected_bundle):
                    raise RuntimeInputError("source-selected publication requires the fixed owner bundle")
                public_bundle = expected_bundle
            elif public_bundle is not None:
                prelease_source_selection()
            loaded = input_bundles(dict(os.environ), args.owner_input_dir, args.source_sha, args.sql_sha,
                                   prelease_runtime_proof_bundle=public_bundle)
        bundles = loaded[:3]
        public_body = loaded[3] if public_bundle is not None else None
        if args.validate_inputs:
            _, readers = validate_bundles(*bundles)
            result = {"status": "validated", "endpoint_count": 4, "reader_count": len(readers)}
        else:
            if args.runtime_dir is None or args.runner_temp is None:
                raise RuntimeInputError("runtime-dir and runner-temp are required")
            if args.native_owner:
                native_runtime_parent(args.runner_temp)
            result = materialize(args.runtime_dir, args.runner_temp, *bundles, prelease_runtime_proof=public_body,
                                 native_source_sha=native_source_sha)
        current = prelease_source_selection(native_source_sha) if args.native_owner else workflow_source_selection()
        if current != selected:
            raise RuntimeInputError("source-selected workflow mode changed")
    except RuntimeInputError as exc:
        return report_blocked(str(exc))
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
