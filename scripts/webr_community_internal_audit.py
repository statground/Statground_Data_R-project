#!/usr/bin/env python3
"""Read-only connectivity audit for an internal Web-R community publisher host.

This intentionally does not invoke the generation loader or publisher. In
particular, publisher ``preflight`` performs SYSTEM SYNC REPLICA and is not a
read-only substitute for this audit. Use a trusted installed ClickHouse client;
the only query is a fixed, single-row SELECT 1.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import materialize_community_publication_runtime as runtime


ENDPOINT_NAMES = ("s1r1", "s1r2", "s2r1", "s2r2")
SELECT_ONE = "SELECT 1 FORMAT TSVRaw"
INVENTORY_SCHEMA = "web-r.community.reader-inventory.v1"
TRANSITION_PATH = "/internal/community-publication/transition"
TRANSITION_INVENTORY_FORMAT = "statground.publication-reader-transition-inventory.v2"
INSTANCE_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
MAX_CONFIG_BYTES = 64 * 1024
MAX_INVENTORY_BYTES = 256 * 1024
MAX_RESPONSE_BYTES = 64 * 1024
MAX_READERS = 16
TOTAL_TIMEOUT_SECONDS = 60.0
PRE_HOLD_SOURCE = "611e524634a7326e28b0fa99bfd2582592bae273"
HOLD_SOURCE = "116cdd92b8fa2d3646cc1bc6b7397d4bb6f93164"
PUBLISHER_WORKFLOW = ".github/workflows/r-project-all.yml"
PUBLISHER_MATERIALIZER = "scripts/materialize_community_publication_runtime.py"
PUBLISHER_SQL_MODULE_SHA256 = "68f988fbab0beee89138cb291da24b6acfce922cabb01294457cf054b2151bf9"
ACTIVE_COMMUNITY_LEASE_SQL = """
SELECT toUInt64(count()) AS active_count
FROM mart_webr.community_feed_publish_lease_v1_local
WHERE lease_name = 'community-feed-v1' AND lease_until > now64(6, 'UTC')
SETTINGS max_execution_time = 6, max_threads = 1
"""


class AuditError(Exception):
    """A failed audit with a sanitized, non-secret explanation."""


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        return None


HTTP_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise AuditError("JSON contains duplicate keys")
        result[key] = value
    return result


def owner_file(path: Path, max_bytes: int, label: str) -> bytes:
    if not path.is_absolute() or path != Path(os.path.normpath(path)):
        raise AuditError(f"{label} path must be normalized and absolute")
    try:
        if path.resolve(strict=True) != path:
            raise AuditError(f"{label} path contains a symlink")
        parent = path.parent.stat()
        if parent.st_uid != os.geteuid() or stat.S_IMODE(parent.st_mode) & 0o022:
            raise AuditError(f"{label} parent directory is not owner-controlled")
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(path, flags)
        try:
            metadata = os.fstat(descriptor)
            if (
                not stat.S_ISREG(metadata.st_mode)
                or metadata.st_uid != os.geteuid()
                or stat.S_IMODE(metadata.st_mode) & 0o077
            ):
                raise AuditError(f"{label} must be an owner-only regular file")
            with os.fdopen(descriptor, "rb", closefd=False) as stream:
                payload = stream.read(max_bytes + 1)
        finally:
            os.close(descriptor)
    except AuditError:
        raise
    except (OSError, RuntimeError) as exc:
        raise AuditError(f"cannot read {label}") from exc
    if not payload or len(payload) > max_bytes:
        raise AuditError(f"{label} has an invalid size")
    return payload


def endpoint_configs(values: list[str]) -> dict[str, Path]:
    parsed: dict[str, Path] = {}
    addresses: set[tuple[str, int]] = set()
    for value in values:
        name, separator, raw_path = value.partition("=")
        if not separator or name not in ENDPOINT_NAMES or name in parsed:
            raise AuditError("exactly four unique named DB endpoints are required")
        path = Path(raw_path)
        payload = owner_file(path, MAX_CONFIG_BYTES, "DB client config")
        if b"<!doctype" in payload.lower() or b"<!entity" in payload.lower():
            raise AuditError("DB client config contains an XML declaration")
        try:
            root = ET.fromstring(payload)
        except ET.ParseError as exc:
            raise AuditError("DB client config is invalid XML") from exc
        if root.tag not in {"clickhouse", "config"}:
            raise AuditError("DB client config has an unexpected root")
        hosts = root.findall("host")
        ports = root.findall("port")
        if len(hosts) != 1 or len(ports) != 1:
            raise AuditError("DB client config must specify one host and port")
        host = (hosts[0].text or "").strip()
        try:
            port = int((ports[0].text or "").strip())
        except ValueError as exc:
            raise AuditError("DB client config has an invalid port") from exc
        if not host or any(character.isspace() for character in host) or not 1 <= port <= 65535:
            raise AuditError("DB client config has an invalid host or port")
        address = (host.lower(), port)
        if address in addresses:
            raise AuditError("DB client configs contain duplicate network endpoints")
        addresses.add(address)
        parsed[name] = path
    if set(parsed) != set(ENDPOINT_NAMES):
        raise AuditError("exactly four unique named DB endpoints are required")
    return {name: parsed[name] for name in ENDPOINT_NAMES}


def canonical_url(raw: Any, *, exact_path: str | None = None) -> urllib.parse.SplitResult:
    if not isinstance(raw, str) or not raw or raw != raw.strip():
        raise AuditError("reader inventory contains an invalid URL")
    try:
        parsed = urllib.parse.urlsplit(raw)
        host = parsed.hostname
        port = parsed.port
    except ValueError as exc:
        raise AuditError("reader inventory contains an invalid URL") from exc
    loopback = host in {"localhost", "127.0.0.1", "::1"}
    if (
        not host
        or parsed.scheme not in ({"http", "https"} if loopback else {"https"})
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or not parsed.path.startswith("/")
        or parsed.path == "/"
        or (exact_path is not None and parsed.path != exact_path)
        or urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, "", "")) != raw
    ):
        raise AuditError("reader inventory contains an unsafe URL")
    _ = port
    return parsed


def reader_inventory(path: Path) -> list[dict[str, str]]:
    payload = owner_file(path, MAX_INVENTORY_BYTES, "reader inventory")
    try:
        value = json.loads(payload, object_pairs_hook=strict_object)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise AuditError("reader inventory is invalid JSON") from exc
    return validated_readers(value)


def validated_readers(value: Any, owner_tokens: dict[str, str] | None = None) -> list[dict[str, str]]:
    if (
        not isinstance(value, dict)
        or set(value) != {"schema", "reader_inventory_revision", "readers"}
        or value["schema"] != INVENTORY_SCHEMA
        or type(value["reader_inventory_revision"]) is not int
        or value["reader_inventory_revision"] <= 0
        or not isinstance(value["readers"], list)
        or not 1 <= len(value["readers"]) <= MAX_READERS
    ):
        raise AuditError("reader inventory has an unexpected shape")
    readers: list[dict[str, str]] = []
    identities: set[str] = set()
    transition_urls: set[str] = set()
    inventory_urls: set[str] = set()
    fields = {"app_service", "instance_id", "inventory_endpoint", "url"}
    if owner_tokens is None:
        fields.add("token_file")
    for raw in value["readers"]:
        if not isinstance(raw, dict) or set(raw) != fields:
            raise AuditError("reader inventory entry has an unexpected shape")
        instance = raw["instance_id"]
        if raw["app_service"] != "web-r" or not isinstance(instance, str) or not INSTANCE_RE.fullmatch(instance):
            raise AuditError("reader inventory contains an invalid instance")
        inventory_url = canonical_url(raw["inventory_endpoint"])
        transition_url = canonical_url(raw["url"], exact_path=TRANSITION_PATH)
        inventory_port = inventory_url.port or (443 if inventory_url.scheme == "https" else 80)
        transition_port = transition_url.port or (443 if transition_url.scheme == "https" else 80)
        if (
            inventory_url.scheme != transition_url.scheme
            or inventory_url.hostname != transition_url.hostname
            or inventory_port != transition_port
            or instance in identities
            or raw["inventory_endpoint"] in inventory_urls
            or raw["url"] in transition_urls
        ):
            raise AuditError("reader inventory identities or origins do not match")
        if owner_tokens is None:
            if not isinstance(raw["token_file"], str):
                raise AuditError("reader token path is invalid")
            token = owner_file(Path(raw["token_file"]), 4096, "reader token")
            try:
                decoded_token = token.decode("utf-8")
            except UnicodeError as exc:
                raise AuditError("reader token is invalid UTF-8") from exc
        else:
            decoded_token = owner_tokens.get(instance)
        if (not isinstance(decoded_token, str) or not 32 <= len(decoded_token) <= 4096
                or any(not 0x21 <= ord(character) <= 0x7E for character in decoded_token)):
            raise AuditError("reader token is invalid")
        identities.add(instance)
        inventory_urls.add(raw["inventory_endpoint"])
        transition_urls.add(raw["url"])
        readers.append({"instance_id": instance, "url": raw["url"], "token": decoded_token})
    return readers


def remaining_timeout(deadline: float, per_call: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise AuditError("audit exceeded its total timeout")
    return min(per_call, remaining)


def check_db(binary: Path, configs: dict[str, Path], deadline: float, per_call: float) -> None:
    if not binary.is_absolute() or not binary.is_file() or not os.access(binary, os.X_OK):
        raise AuditError("ClickHouse client binary is unavailable")
    for name, path in configs.items():
        try:
            result = subprocess.run(
                [str(binary), "--config-file", str(path), "--query", SELECT_ONE],
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, check=False,
                timeout=remaining_timeout(deadline, per_call),
            )
        except subprocess.TimeoutExpired as exc:
            raise AuditError(f"{name} DB read timed out") from exc
        except OSError as exc:
            raise AuditError(f"{name} DB read could not start") from exc
        if result.returncode != 0 or result.stdout.strip() != "1":
            raise AuditError(f"{name} DB read failed")


def check_readers(readers: list[dict[str, str]], deadline: float, per_call: float) -> dict[str, tuple[Any, Any]]:
    observations: dict[str, tuple[Any, Any]] = {}
    for reader in readers:
        nonce = str(uuid.uuid4())
        url = reader["url"] + "?" + urllib.parse.urlencode({"inventory_nonce": nonce})
        request = urllib.request.Request(
            url,
            method="GET",
            headers={
                "Authorization": "Bearer " + reader["token"],
                "Accept": "application/json",
                "Cache-Control": "no-store",
            },
        )
        try:
            with HTTP_OPENER.open(request, timeout=remaining_timeout(deadline, per_call)) as response:
                if response.status != 200 or response.geturl() != url:
                    raise AuditError("reader inventory GET was not a direct HTTP 200")
                payload = response.read(MAX_RESPONSE_BYTES + 1)
        except AuditError:
            raise
        except urllib.error.HTTPError as exc:
            status = exc.code
            exc.close()
            raise AuditError(f"reader inventory GET failed with HTTP {status}") from None
        except (urllib.error.URLError, OSError, TimeoutError):
            raise AuditError("reader inventory GET failed") from None
        if len(payload) > MAX_RESPONSE_BYTES:
            raise AuditError("reader inventory response is too large")
        try:
            value = json.loads(payload, object_pairs_hook=strict_object)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise AuditError("reader inventory response is invalid JSON") from exc
        if (
            not isinstance(value, dict)
            or value.get("format") != TRANSITION_INVENTORY_FORMAT
            or value.get("app_service") != "web-r"
            or value.get("domain") != "community"
            or value.get("reader_instance") != reader["instance_id"]
            or value.get("inventory_nonce") != nonce
            or value.get("phase") != "steady"
            or value.get("admission_open") is not True
            or type(value.get("inflight")) is not int
            or value["inflight"] < 0
        ):
            raise AuditError("reader inventory GET did not prove a steady reader")
        observations[reader["instance_id"]] = (value.get("reader_epoch_uuid"), value.get("serving_authority_sha256"))
    return observations


def check_stable_reader_authority(first: dict[str, tuple[Any, Any]], second: dict[str, tuple[Any, Any]]) -> None:
    if len(first) < 2 or first != second:
        raise AuditError("reader observations did not prove two or more stable epochs")
    authority_hashes = set()
    epochs = set()
    for epoch, authority in first.values():
        try:
            epoch_uuid = uuid.UUID(epoch) if isinstance(epoch, str) else None
        except ValueError:
            epoch_uuid = None
        if epoch_uuid is None or epoch_uuid.int == 0 or str(epoch_uuid) != epoch:
            raise AuditError("reader observation did not report a valid epoch")
        if not isinstance(authority, str) or not re.fullmatch(r"[0-9a-f]{64}", authority) or authority == "0" * 64:
            raise AuditError("reader observation did not report a serving authority")
        epochs.add(epoch)
        authority_hashes.add(authority)
    if len(epochs) != len(first) or len(authority_hashes) != 1:
        raise AuditError("readers did not prove distinct epochs with the same serving authority")


def owner_manifest_checks(manifest: dict[str, Any], workflow_sha: str, materializer_sha: str) -> dict[str, bool]:
    fields = {"schema", "source_sha", "sql_commit_sha", "workflow_sha256", "materializer_sha256",
              "runner_name", "reader_inventory_revision", "files"}
    source = manifest.get("source_sha")
    files = manifest.get("files")
    return {
        "manifest_fields_match": set(manifest) == fields,
        "manifest_schema_matches": manifest.get("schema") == "web-r.community.owner-inputs.v1",
        "reviewed_source_is_sha": isinstance(source, str) and bool(runtime.SHA40.fullmatch(source)),
        "sql_pin_matches": manifest.get("sql_commit_sha") == runtime.SQL_SHA,
        "runner_name_matches": manifest.get("runner_name") == runtime.RUNNER_NAME,
        "workflow_hash_matches": manifest.get("workflow_sha256") == workflow_sha,
        "materializer_hash_matches": manifest.get("materializer_sha256") == materializer_sha,
        "reader_revision_valid": type(manifest.get("reader_inventory_revision")) is int and manifest["reader_inventory_revision"] > 0,
        "file_digest_fields_valid": isinstance(files, dict) and set(files) == set(runtime.OWNER_FILES)
        and all(isinstance(value, str) and bool(runtime.SHA64.fullmatch(value)) for value in files.values()),
    }


def checked_owner_manifest() -> tuple[Path, dict[str, bytes], bytes, dict[str, Any]]:
    source = os.environ.get("GITHUB_SHA", "")
    if (os.geteuid() == 0 or not runtime.SHA40.fullmatch(source)
            or os.environ.get("RUNNER_NAME") != runtime.RUNNER_NAME
            or os.environ.get("RUNNER_ENVIRONMENT") != "self-hosted"
            or os.environ.get("GITHUB_REPOSITORY") != "statground/Statground_Data_R-project"):
        raise AuditError("owner metadata read requires the expected publisher runner context")
    root = Path(__file__).resolve().parents[1]
    try:
        head = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], stderr=subprocess.DEVNULL, timeout=5).decode().strip()
        if head != source:
            raise AuditError("owner metadata read requires the exact checked-out source")
        source_files = {}
        for name in (PUBLISHER_WORKFLOW, PUBLISHER_MATERIALIZER):
            committed = subprocess.check_output(["git", "-C", str(root), "show", source + ":" + name], stderr=subprocess.DEVNULL, timeout=5)
            if len(committed) > 512 * 1024 or (root / name).read_bytes() != committed:
                raise AuditError("owner metadata read found changed publication source files")
            source_files[name] = committed
        runtime.private_owner_directory(runtime.OWNER_INPUT_DIR)
        raw = runtime.private_owner_bytes(runtime.OWNER_INPUT_DIR / "manifest.json", 16 * 1024)
        manifest = runtime.private_json(raw)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        raise AuditError("owner manifest metadata is unavailable or invalid") from None
    if not isinstance(manifest, dict):
        raise AuditError("owner manifest must be a JSON object")
    return root, source_files, raw, manifest


def read_owner_manifest_checks(*, include_history: bool = False, verify_bundle_bytes: bool = False) -> dict[str, Any]:
    root, source_files, raw, manifest = checked_owner_manifest()
    workflow_sha = hashlib.sha256(source_files[PUBLISHER_WORKFLOW]).hexdigest()
    materializer_sha = hashlib.sha256(source_files[PUBLISHER_MATERIALIZER]).hexdigest()
    checks: dict[str, Any] = dict(owner_manifest_checks(manifest, workflow_sha, materializer_sha))
    if include_history or verify_bundle_bytes:
        reviewed = manifest.get("source_sha")
        history: dict[str, bool] = {}
        candidates = [("stored_workflow_matches_pre_hold", PRE_HOLD_SOURCE)]
        if isinstance(reviewed, str) and runtime.SHA40.fullmatch(reviewed):
            candidates.append(("stored_workflow_matches_its_reviewed_source", reviewed))
        for key, commit in candidates:
            try:
                historical = subprocess.check_output(
                    ["git", "-C", str(root), "show", commit + ":" + PUBLISHER_WORKFLOW],
                    stderr=subprocess.DEVNULL, timeout=5,
                )
            except (OSError, subprocess.SubprocessError):
                history[key] = False
            else:
                history[key] = hashlib.sha256(historical).hexdigest() == manifest.get("workflow_sha256")
        checks["history"] = history
    if verify_bundle_bytes:
        if not all(passed for key, passed in checks.items() if key not in {"workflow_hash_matches", "history"}):
            raise AuditError("owner bundle digests require valid runtime metadata")
        if not checks["history"].get("stored_workflow_matches_its_reviewed_source"):
            raise AuditError("owner bundle digests require the reviewed workflow source")
        checks["custody"] = verify_owner_bundle_digests(manifest, raw)
    return checks


def verify_owner_bundle_digests(manifest: dict[str, Any], manifest_bytes: bytes) -> dict[str, bool]:
    owner_dir = runtime.OWNER_INPUT_DIR
    try:
        before = runtime.private_owner_directory(owner_dir)
        checks = {}
        for name in runtime.OWNER_FILES:
            content = runtime.private_owner_bytes(owner_dir / name, runtime.MAX_BUNDLE_BYTES)
            checks[name] = hashlib.sha256(content).hexdigest() == manifest["files"][name]
        after = runtime.private_owner_directory(owner_dir)
        if ((before.st_dev, before.st_ino, before.st_mtime_ns, before.st_ctime_ns)
                != (after.st_dev, after.st_ino, after.st_mtime_ns, after.st_ctime_ns)
                or runtime.private_owner_bytes(owner_dir / "manifest.json", 16 * 1024) != manifest_bytes):
            raise AuditError("owner bundle changed during digest verification")
        return checks
    except (OSError, RuntimeError):
        raise AuditError("owner bundle digest verification could not establish custody") from None


def held_owner_inputs() -> tuple[dict[str, str], list[dict[str, str]]]:
    root, source_files, owner_bytes, manifest = checked_owner_manifest()

    def git_file(commit: str, name: str) -> bytes:
        return subprocess.check_output(
            ["git", "-C", str(root), "show", commit + ":" + name], stderr=subprocess.DEVNULL, timeout=5,
        )

    try:
        old_workflow = git_file(PRE_HOLD_SOURCE, PUBLISHER_WORKFLOW)
        held_workflow = git_file(HOLD_SOURCE, PUBLISHER_WORKFLOW)
        materializer = source_files[PUBLISHER_MATERIALIZER]
        if (source_files[PUBLISHER_WORKFLOW] != held_workflow
                or materializer != git_file(HOLD_SOURCE, PUBLISHER_MATERIALIZER)
                or materializer != git_file(PRE_HOLD_SOURCE, PUBLISHER_MATERIALIZER)):
            raise AuditError("reader-only proof requires the exact held publisher sources")
        checks = owner_manifest_checks(manifest, hashlib.sha256(old_workflow).hexdigest(), hashlib.sha256(materializer).hexdigest())
        if not all(checks.values()):
            raise AuditError("reader-only proof requires the exact reviewed owner manifest")
        reviewed = manifest["source_sha"]
        ancestry = subprocess.run(
            ["git", "-C", str(root), "merge-base", "--is-ancestor", reviewed, PRE_HOLD_SOURCE],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5, check=False,
        )
        if (ancestry.returncode != 0 or git_file(reviewed, PUBLISHER_WORKFLOW) != old_workflow
                or git_file(reviewed, PUBLISHER_MATERIALIZER) != materializer):
            raise AuditError("reader-only proof requires an ancestor with the reviewed byte hashes")
        runtime.private_owner_directory(runtime.OWNER_INPUT_DIR)
        inputs = []
        for name in runtime.OWNER_FILES:
            body = runtime.private_owner_bytes(runtime.OWNER_INPUT_DIR / name, runtime.MAX_BUNDLE_BYTES)
            if hashlib.sha256(body).hexdigest() != manifest["files"][name]:
                raise AuditError("reader-only proof found a changed owner bundle")
            inputs.append(runtime.private_json(body))
        if runtime.private_owner_bytes(runtime.OWNER_INPUT_DIR / "manifest.json", 16 * 1024) != owner_bytes:
            raise AuditError("reader-only proof found a changed owner manifest")
        configs, inventory, tokens = inputs
        configs, _ = runtime.validate_bundles(configs, inventory, tokens)
        for xml in configs.values():
            root_xml = ET.fromstring(xml)
            users = root_xml.findall(".//user")
            if len(users) != 1 or root_xml.find("user") is not users[0] or users[0].text != runtime.PUBLISHER_USER:
                raise AuditError("reader-only proof found a different publisher principal")
    except (OSError, RuntimeError, subprocess.SubprocessError):
        raise AuditError("reader-only proof could not establish private owner binding") from None
    if inventory["reader_inventory_revision"] != manifest["reader_inventory_revision"]:
        raise AuditError("reader-only proof found a different reader revision")
    return configs, validated_readers(inventory, tokens)


def held_reader_inventory() -> list[dict[str, str]]:
    return held_owner_inputs()[1]


def held_reader_check(readers: list[dict[str, str]]) -> tuple[dict[str, Any], bool]:
    deadline = time.monotonic() + TOTAL_TIMEOUT_SECONDS
    first: dict[str, tuple[Any, Any]] = {}
    second: dict[str, tuple[Any, Any]] = {}
    errors = []
    for reader in readers:
        try:
            first.update(check_readers([reader], deadline, 10))
            second.update(check_readers([reader], deadline, 10))
        except AuditError as exc:
            errors.append(str(exc))
    stable = len(first) == len(readers) and len(second) == len(readers) and not errors
    if stable:
        try:
            check_stable_reader_authority(first, second)
        except AuditError as exc:
            stable = False
            errors.append(str(exc))
    origins = {urllib.parse.urlsplit(reader["url"]).hostname for reader in readers}
    return {
        "status": "held_reader_only",
        "reader_count": len(readers),
        "first_success_count": len(first),
        "second_success_count": len(second),
        "stable_shared_authority": stable,
        "www_origin_present": "www.web-r.org" in origins,
        "testgo_origin_present": "testgo.web-r.org" in origins,
        "errors": errors,
        "publication_ready": False,
    }, stable


def pinned_sql_module(path: Path) -> Any:
    if hashlib.sha256(path.read_bytes()).hexdigest() != PUBLISHER_SQL_MODULE_SHA256:
        raise AuditError("native read requires the exact pinned SQL publisher source")
    name = "webr_pinned_publisher_sql"
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise AuditError("pinned SQL source could not be loaded")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def check_active_lease_counts(result: dict[str, list[dict[str, Any]]]) -> int:
    if set(result) != set(ENDPOINT_NAMES):
        raise AuditError("active lease readback requires all four endpoints")
    counts = []
    for rows in result.values():
        value = rows[0].get("active_count") if len(rows) == 1 else None
        if isinstance(value, str) and re.fullmatch(r"[0-9]{1,20}", value):
            value = int(value)
        if type(value) is not int or value < 0:
            raise AuditError("active lease result is incomplete")
        counts.append(value)
    if len(set(counts)) != 1:
        raise AuditError("active lease counts disagree between endpoints")
    return counts[0]


def held_native_readback(binary: Path, sql_path: Path) -> dict[str, Any]:
    configs, readers = held_owner_inputs()
    module = pinned_sql_module(sql_path)
    with tempfile.TemporaryDirectory(prefix="webr-native-readback.", dir=os.environ["RUNNER_TEMP"]) as owned:
        root = Path(owned)
        for endpoint, xml in configs.items():
            runtime.write_owner_only(root / f"{endpoint}.xml", xml.encode())
        verified = endpoint_configs([f"{endpoint}={root / (endpoint + '.xml')}" for endpoint in configs])
        endpoints = module.parse_endpoints([f"{endpoint}={path}" for endpoint, path in verified.items()])
        client = module.Client(binary, endpoints)
        client.set_operation_deadline(time.monotonic() + 35)
        try:
            publisher = module.Publisher(client, endpoints)
            state = publisher.latest_state()
            authority = module.canonical_json_hash(state.authority())
            lease_count = check_active_lease_counts(publisher.all_queries(ACTIVE_COMMUNITY_LEASE_SQL))
        except (module.PublishError, OSError, ValueError, KeyError):
            raise AuditError("native read did not prove a single current authority on all four endpoints") from None
    deadline = time.monotonic() + 45
    first = check_readers(readers, deadline, 10)
    second = check_readers(readers, deadline, 10)
    check_stable_reader_authority(first, second)
    if {digest for _, digest in second.values()} != {authority}:
        raise AuditError("the reader authority differs from the native current authority")
    return {
        "status": "held_native_authority_readback",
        "native_endpoint_count": len(endpoints),
        "live_reader_count": len(readers),
        "native_current_matches_readers": True,
        "published_day": state.published_at[:10],
        "active_publication_lease_count": lease_count,
        "publication_ready": False,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", action="append", default=[], help="name=/absolute/owner-only/client.xml")
    parser.add_argument("--reader-inventory", type=Path, help="required unless --db-only is set")
    parser.add_argument("--clickhouse-client", type=Path, default=Path("/usr/bin/clickhouse-client"))
    parser.add_argument("--timeout-seconds", type=float, default=5.0)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--db-only", action="store_true", help="skip reader GETs and report DB connectivity only")
    mode.add_argument("--readers-only", action="store_true", help="skip native database connectivity checks")
    mode.add_argument("--owner-metadata", action="store_true", help="report manifest comparisons without reading private runtime bundles")
    mode.add_argument("--held-reader-proof", action="store_true", help="read reader inventories while the exact publisher hold remains in source")
    mode.add_argument("--held-native-proof", action="store_true", help="compare pinned native CURRENT and both readers under the exact hold")
    parser.add_argument("--native-sql-module", type=Path, help="immutable SQL publisher source for native CURRENT")
    parser.add_argument("--compare-reviewed-workflow", action="store_true", help="also compare the stored workflow pin to its reviewed and pre-hold Git sources")
    parser.add_argument("--verify-owner-bundle-digests", action="store_true", help="check owner bundle bytes against reviewed digests without using credentials")
    parser.add_argument("--verify-stable-authority", action="store_true", help="repeat reader GETs and check stable epochs and shared serving authority")
    args = parser.parse_args(argv)
    try:
        if args.held_native_proof:
            if args.native_sql_module is None:
                raise AuditError("native proof requires the pinned SQL publisher source")
            print(json.dumps(held_native_readback(args.clickhouse_client, args.native_sql_module), sort_keys=True))
            return 0
        if args.held_reader_proof:
            report, stable = held_reader_check(held_reader_inventory())
            print(json.dumps(report, sort_keys=True))
            return 0 if stable else 2
        if args.owner_metadata:
            checks = read_owner_manifest_checks(include_history=args.compare_reviewed_workflow, verify_bundle_bytes=args.verify_owner_bundle_digests)
            status = "owner_digest_proof_only" if args.verify_owner_bundle_digests else "owner_metadata_only"
            print(json.dumps({"status": status, **checks}, sort_keys=True))
            return 0
        if not 0 < args.timeout_seconds <= 10:
            raise AuditError("per-call timeout must be between 0 and 10 seconds")
        if args.db_only and args.verify_stable_authority:
            raise AuditError("stable serving authority requires reader GETs")
        configs = {} if args.readers_only else endpoint_configs(args.endpoint)
        readers: list[dict[str, str]] = []
        if not args.db_only:
            if args.reader_inventory is None:
                raise AuditError("reader inventory is required for the full audit")
            readers = reader_inventory(args.reader_inventory)
        deadline = time.monotonic() + TOTAL_TIMEOUT_SECONDS
        if not args.readers_only:
            check_db(args.clickhouse_client, configs, deadline, args.timeout_seconds)
        if not args.db_only:
            first = check_readers(readers, deadline, args.timeout_seconds)
            if args.verify_stable_authority:
                check_stable_reader_authority(first, check_readers(readers, deadline, args.timeout_seconds))
        result = {
            "status": "db_connectivity_only" if args.db_only else "reader_connectivity_only" if args.readers_only else "audit_pass",
            "database_endpoint_count": len(configs),
            "reader_count": len(readers),
            "reader_get_checked": not args.db_only,
            "publication_ready": False,
        }
        if args.verify_stable_authority:
            result["stable_shared_authority"] = True
        print(json.dumps(result, sort_keys=True))
        return 0
    except AuditError as exc:
        print(json.dumps({"status": "blocked", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
