"""Execute and reconcile approved owner publication jobs in the test shadow lane."""

import argparse
from base64 import b64encode
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import importlib.util
from io import BytesIO
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener, urlopen
from uuid import UUID
from zipfile import BadZipFile, ZIP_DEFLATED, ZipFile, ZipInfo
from zoneinfo import ZoneInfo

from owned_publication import (Blocked, Credentials, HEX, ID, Jobs, MIRTYPE_PRODUCTION_READBACK, REQUEST_SCHEMA, SOURCE_JOB,
                               canonical, digest, matches, normalize, private_path,
                               signed_receipt, strict_json, verify_receipt)
import publish_webr_editorial_notebook as notebook


RUNNER_HASH = "211d27146ff3f74b53f3d17cc0450d97c70de3ba52a002cab28da5ba7e615ad4"
NODE_VERSION = "v22.24.0"
WEBR_VERSION = "0.6.1"
MAX_TREE = 160 * 1024 * 1024
MIRTYPE_TEST_CONFIG = Path("/etc/mirtype-publication-test/job.json")
MIRTYPE_REPOSITORY = "statground/mirtype_contents"
MIRTYPE_SELECTION = "publication/test.json"
MIRTYPE_TEST_ORIGIN = "https://test.mirtype.com"
MIRTYPE_PRODUCTION_ORIGINS = ("https://www.mirtype.com", "https://mirtype.com")
MIRTYPE_PUBLICATION_STATE = Path.home() / ".local/state"
GIT_SHA1 = re.compile(r"[a-f0-9]{40}")
NO_ACTIONS = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1",
              "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null",
              "GIT_TERMINAL_PROMPT": "0"}


def command(argv, *, timeout=60, cwd=None):
    try:
        process = subprocess.run(argv, env=NO_ACTIONS, cwd=cwd, timeout=timeout, check=True,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except (OSError, subprocess.SubprocessError):
        # Child diagnostics may contain source text or machine paths.
        raise Blocked("owned_subprocess_refused") from None
    if len(process.stdout) > MAX_TREE:
        raise Blocked("owned_subprocess_output_limit")
    return process.stdout


def git(repo, *args):
    return command(["/usr/bin/git", "-C", str(repo), *args])


def source_file(repo, rev, path):
    record = git(repo, "ls-tree", "-z", rev, "--", path)
    if len(record.split(b"\0")) != 2:
        raise Blocked("source_file_missing")
    if not record.startswith((b"100644 blob ", b"100755 blob ")):
        raise Blocked("source_file_type")
    return git(repo, "show", f"{rev}:{path}")


def exact_repo_origin(repo, repository):
    remote = git(repo, "remote", "get-url", "origin").decode().strip()
    if remote not in {f"git@github.com:{repository}.git", f"https://github.com/{repository}.git"}:
        raise Blocked("source_repository_mismatch")


def exact_repo(repo, repository, commit):
    exact_repo_origin(repo, repository)
    if git(repo, "rev-parse", f"{commit}^{{commit}}").decode().strip() != commit:
        raise Blocked("source_commit_mismatch")


def materialize(repo, rev, prefix, target):
    """Treat reviewed Git files as data, and reject links and submodules."""
    total = 0
    rows = git(repo, "ls-tree", "-lr", "-z", rev, "--", prefix)
    if not rows:
        raise Blocked("source_tree_missing")
    for row in filter(None, rows.split(b"\0")):
        fields, name = row.split(b"\t", 1)
        mode, kind, oid, size = fields.split()
        relative = PurePosixPath(name.decode("utf-8"))
        if (mode not in {b"100644", b"100755"} or kind != b"blob" or relative.is_absolute()
                or ".." in relative.parts or not str(relative).startswith(prefix.rstrip("/") + "/")):
            raise Blocked("source_tree_member")
        total += int(size)
        if total > MAX_TREE:
            raise Blocked("source_tree_limit")
        content = git(repo, "cat-file", "blob", oid.decode())
        destination = target.joinpath(*relative.parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(content)


def tree_digest(path):
    parts = {}
    for item in sorted(path.rglob("*")):
        if item.is_symlink():
            if not item.resolve().is_relative_to(path.resolve()):
                raise Blocked("runtime_cache_link")
            parts[item.relative_to(path).as_posix()] = {"link": os.readlink(item)}
        elif item.is_file():
            parts[item.relative_to(path).as_posix()] = digest(item.read_bytes())
        elif not item.is_dir():
            raise Blocked("runtime_cache_file_type")
    return digest(canonical(parts))


def offline_node(node, tools, output, packages, args, timeout=100):
    # Only the approved dependency cache and one artifact directory are mounted.
    return command(["/usr/bin/prlimit", "--fsize=16777216", "--cpu=90", "--",
                    "/usr/bin/bwrap", "--unshare-all", "--die-with-parent", "--new-session",
                    "--cap-drop", "ALL", "--ro-bind", "/usr", "/usr", "--ro-bind", "/lib", "/lib",
                    "--ro-bind", "/lib64", "/lib64", "--proc", "/proc", "--dev", "/dev",
                    "--tmpfs", "/tmp", "--clearenv", "--setenv", "HOME", "/tmp",
                    "--ro-bind", str(node), "/node", "--ro-bind", str(tools), "/tools",
                    "--ro-bind", str(packages), "/packages", "--bind", str(output), "/artifact",
                    "--chdir", "/artifact", "/node", "--max-old-space-size=512", *args], timeout=timeout)


def deterministic_zip(slug, files):
    output = BytesIO()
    with ZipFile(output, "w") as bundle:
        for name, data in sorted(files.items()):
            entry = ZipInfo(slug + "/" + name)
            entry.compress_type = ZIP_DEFLATED
            entry.external_attr = 0o100600 << 16
            bundle.writestr(entry, data)
    return output.getvalue()


def notebook_runtime(approval, tools):
    settings = approval["runtime"]
    node = Path(settings["node"]).resolve()
    packages = Path(settings["packages"]).resolve()
    module_root = tools / "node_modules"
    if (digest(node.read_bytes()) != settings["node_sha256"]
            or tree_digest(packages) != settings["packages_sha256"]
            or tree_digest(module_root) != settings["modules_sha256"]
            or digest((tools / "webr-notebook-runner.mjs").read_bytes()) != RUNNER_HASH
            or json.loads((module_root / "webr/package.json").read_bytes())["version"] != WEBR_VERSION):
        raise Blocked("notebook_runtime_pin")
    return node, packages


def runtime_input(spec, versions):
    names = spec["required_packages"]
    if any(name not in versions or not re.fullmatch(r"[0-9][0-9A-Za-z.+-]{0,39}", versions[name]) for name in names):
        raise Blocked("unqualified_r_package")
    packages = [{"name": name, "version": versions[name]} for name in names]
    cells = spec["cells"]
    if packages:
        script = [
            'dir.create("/tmp/editorial-library")',
            'webr::mount("/tmp/editorial-library", "/packages", type="nodefs")',
            '.libPaths(c("/tmp/editorial-library", .libPaths()))',
        ]
        for pkg in packages:
            name, version = json.dumps(pkg["name"]), json.dumps(pkg["version"])
            script.append(f"stopifnot(requireNamespace({name}, quietly=TRUE), "
                          f"as.character(utils::packageVersion({name})) == {version})")
        script.append('cat("Editorial package cache verified\\n")')
        cells = [{"id": 0, "mode": "r", "source": "\n".join(script)}, *cells]
    return {**spec, "required_packages": [], "cells": cells, "editorial_packages": packages}


def prepared_document(document, spec):
    return {**document, "description": spec["description"],
            "created_at": document["id"][:10] + "T09:30:00+09:00"}


def build_notebook(request, approval, output):
    repo, revision = Path(approval["repository_path"]), request["commit_sha"]
    tools = Path(approval["runtime"]["tools"]).resolve()
    tools_commit = approval["tools_commit"]
    for file in ("prepare.py", "preview.mjs", "package-lock.json"):
        if (tools / file).read_bytes() != source_file(repo, tools_commit, "notebooks/tools/" + file):
            raise Blocked("notebook_tools_pin")
    node, packages = notebook_runtime(approval, tools)
    slug, = request["content_ids"]
    path = f"notebooks/{slug[:4]}/{slug}"
    with TemporaryDirectory(dir=output) as temp:
        scratch = Path(temp)
        materialize(repo, revision, path, scratch)
        compile_script = scratch / "notebooks/tools/prepare.py"
        compile_script.parent.mkdir()
        shutil.copyfile(tools / "prepare.py", compile_script)
        command([sys.executable, "-B", str(compile_script), path + "/notebook.json",
                 "--output", str(output / "input.json")])
    spec = json.loads((output / "input.json").read_bytes())
    runtime = runtime_input(spec, approval["runtime"]["versions"])
    (output / "runtime.json").write_bytes(canonical(runtime))
    version = offline_node(node, tools, output, packages, ["--version"]).decode().strip()
    if version != NODE_VERSION:
        raise Blocked("notebook_node_version")
    offline_node(node, tools, output, packages, ["/tools/webr-notebook-runner.mjs", "--input",
                                                 "/artifact/runtime.json", "--output", "/artifact/result.json"])
    offline_node(node, tools, output, packages, ["/tools/preview.mjs", "/artifact/input.json",
                                                 "/artifact/result.json", "/artifact", "/artifact/runtime.json"])
    files = {name: (output / name).read_bytes() for name in ("index.html", "input.json",
                                                            "notebook-document.json", "result.json")}
    document = json.loads(files["notebook-document.json"])
    executed = json.loads(files["result.json"])
    session = executed["runtime_sessionInfo"]
    r_version = re.search(r"^R version ([0-9.]+)", session)
    if (not r_version or "Platform: wasm32-unknown-emscripten" not in session
            or document["id"] != slug or document["title"] != spec["title"] or
            {cell["id"] for cell in document["data_rcode_result"]}
            != {cell["id"] for cell in spec["cells"] if cell["mode"] == "r"}):
        raise Blocked("notebook_execution_output")
    files["testgo-catalog.json"] = canonical({"schema": "webr.test-editorial-catalog.v1",
                                            "entries": [prepared_document(document, spec)]})
    return files, {"node": version, "webr": WEBR_VERSION, "r": r_version[1], "runner_sha256": RUNNER_HASH,
                   "runtime_config_sha256": digest(canonical(runtime)),
                   "packages": runtime["editorial_packages"],
                   "execution_sha256": digest(canonical(executed))}


def load_mirtype(approval):
    root = Path(approval["controller"])
    controller = approval["tools_commit"]
    exact_repo(root, MIRTYPE_REPOSITORY, controller)
    if (git(root, "rev-parse", "HEAD").decode().strip() != controller
            or git(root, "status", "--porcelain", "--untracked-files=all", "--", "tools")):
        raise Blocked("mirtype_controller_pin")
    spec = importlib.util.spec_from_file_location("installed_mirtype_test_queue", root / "tools/publish_test_queue.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def mirtype_selection(request, approval):
    module = load_mirtype(approval)
    repo, source = approval["repository_path"], request["commit_sha"]
    selector = approval["selector_commit"]
    descriptor = module.document(repo, selector, MIRTYPE_SELECTION)
    if (descriptor.get("source") != source or descriptor.get("schema") != "mirtype.test-publication.v1"
            or descriptor.get("reviewed_scope") not in {module.DAILY_SCOPE, module.ARTICLE_SCOPE}):
        raise Blocked("mirtype_current_review")
    base = approval["base_commit"]
    git(repo, "merge-base", "--is-ancestor", base, source)
    git(repo, "merge-base", "--is-ancestor", source, selector)
    checks, notice = module.candidates(repo, base, source, descriptor["reviewed_scope"])
    ids = {row["id"] for row, _ in checks}
    if notice:
        ids.add(notice["id"])
    if ids != set(request["content_ids"]):
        raise Blocked("mirtype_reviewed_ids")
    return module, checks, notice, descriptor


def build_mirtype(request, approval, _output):
    module, checks, notice, descriptor = mirtype_selection(request, approval)
    module.validate(approval["repository_path"], approval["base_commit"], request["commit_sha"])
    payload = {"request": descriptor, "checks": checks, "notice": notice}
    return {"mirtype-test-selection.json": canonical(payload)}, {"controller_commit": approval["tools_commit"]}


def mirtype_artifact_selection(request, approval, artifact):
    module, checks, notice, descriptor = mirtype_selection(request, approval)
    payload = {"request": descriptor, "checks": checks, "notice": notice}
    if (artifact.files()["mirtype-test-selection.json"] != canonical(payload)
            or artifact.manifest["runtime"]["controller_commit"] != approval["tools_commit"]):
        raise Blocked("mirtype_candidate_changed")
    return module, payload


def stage_mirtype_test(request, approval, artifact):
    module, selected = mirtype_artifact_selection(request, approval, artifact)
    if (module.HOST != "https://test.mirtype.com" or module.SITEMAP_ORIGINS
            or module.CONFIG != MIRTYPE_TEST_CONFIG
            or module.STATE != Path.home() / ".local/state/mirtype-test-publication"
            or module.WRITER != "/usr/local/sbin/mirtype-publish-test"):
        raise Blocked("mirtype_native_test_boundary")

    source = request["commit_sha"]
    parent = approval["native_test_parent_generation"]
    transform = approval["transform"]
    if not matches(HEX, parent):
        raise Blocked("mirtype_native_parent_invalid")
    generation = module.release_id(source, transform)
    receipt_path = module.STATE / "verified.json"

    def select_request(current):
        if canonical(current) != canonical(selected["request"]):
            raise Blocked("mirtype_native_selection_changed")
        return True

    def check_contents(checks, notice):
        if canonical([checks, notice]) != canonical([selected["checks"], selected["notice"]]):
            raise Blocked("mirtype_native_candidate_changed")

    def before_publish(target, serving, checks, notice):
        if target != source or serving != parent:
            raise Blocked("mirtype_native_parent_changed")
        check_contents(checks, notice)

    def readback(checks, notice, desired):
        if desired != generation:
            raise Blocked("mirtype_native_generation_changed")
        check_contents(checks, notice)
        module.verify_release(checks, notice, desired)

    def same_pending(pending):
        return (pending.get("source") == source and pending.get("base") == approval["base_commit"]
                and pending.get("transform") == transform and not pending.get("restore_required"))

    with os.fdopen(os.open(module.STATE / "lock", os.O_RDWR | os.O_NOFOLLOW), "rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return None  # Leave the signed job validated for the next worker pass.
        config = json.loads(module.CONFIG.read_bytes())
        if (Path(config["source_repository"]).resolve() != Path(approval["repository_path"]).resolve()
                or config["transform"] != transform):
            raise Blocked("mirtype_native_configuration_changed")
        pending_path = module.STATE / "pending.json"
        if pending_path.exists() and not same_pending(json.loads(pending_path.read_bytes())):
            raise Blocked("mirtype_native_pending_requires_reconciliation")
        try:
            module.reconcile(before_publish=before_publish, readback=readback, select_request=select_request)
        except (subprocess.SubprocessError, OSError, RuntimeError) as error:
            # The native pending record resolves a missing acknowledgement at the next pass.
            # A semantic mismatch still uses the native controller's retry and rollback limit.
            if (isinstance(error, (subprocess.SubprocessError, OSError, module.ReadbackMismatch))
                    and pending_path.exists() and same_pending(json.loads(pending_path.read_bytes()))):
                return None
            raise Blocked("mirtype_native_test_reconciliation_failed") from None
        except ValueError:
            raise Blocked("mirtype_native_test_reconciliation_failed") from None
        if pending_path.exists() or not receipt_path.is_file():
            raise Blocked("mirtype_native_receipt_missing")
        receipt_bytes = receipt_path.read_bytes()
        receipt = json.loads(receipt_bytes)
        ids = sorted(row["id"] for row, _ in selected["checks"])
        notice_id = selected["notice"]["id"] if selected["notice"] else None
        if (receipt.get("source") != source or receipt.get("generation") != generation
                or sorted(receipt.get("verified_ids", [])) != ids or receipt.get("verified_notice") != notice_id):
            raise Blocked("mirtype_native_receipt_mismatch")
    return {"source_commit": source, "generation": generation, "receipt_sha256": digest(receipt_bytes)}


def community_review_inputs(repo, revision, tools_commit, scratch, tools, cover_ids):
    materialize(repo, revision, "r-community/posts", scratch)
    for slug in cover_ids:
        if not re.fullmatch(r"[a-z0-9-]+", slug):
            raise Blocked("community_cover_id")
        materialize(repo, revision, f"r-community/workshop-artwork/{slug}", scratch)
    directory = scratch / "r-community/tools"
    directory.mkdir()
    for name in tools:
        (directory / name).write_bytes(source_file(repo, tools_commit, f"r-community/tools/{name}"))
    return directory


def build_community(request, approval, output):
    repo, revision = Path(approval["repository_path"]), request["commit_sha"]
    if not approval.get("selection_path"):
        # The upstream review is useful on held manuscripts, but is never an admission proof.
        selection = None
    else:
        pin = approval["selection_commit"]
        selection = json.loads(source_file(repo, pin, approval["selection_path"]))
    cover_ids = (selection["existing_workshop_cover_ids"] if selection is not None
                 else approval.get("review_cover_ids", []))
    with TemporaryDirectory(dir=output) as temp:
        scratch = Path(temp)
        tools = community_review_inputs(repo, revision, approval["tools_commit"], scratch,
                                        ("prepare.py", "inventory.py"), cover_ids)
        name = output / "r-community-review.json"
        try:
            command([sys.executable, "-B", str(tools / "prepare.py"), "--output", str(name)], timeout=90)
        except Blocked:
            raise Blocked("community_manuscript_validation") from None
        covers = {}
        for slug in cover_ids:
            assets = scratch / "r-community/workshop-artwork" / slug
            metadata = json.loads((assets / "cover.json").read_bytes())
            image = (assets / "cover.webp").read_bytes()
            checksum = digest(image)
            if ((metadata.get("workshop_slug") or metadata.get("occurrence_key")) != slug
                    or metadata["sha256"] != checksum
                    or image[:4] != b"RIFF" or image[8:12] != b"WEBP"):
                raise Blocked("community_cover_digest")
            covers[slug] = {"workshop_uuid": metadata["workshop_uuid"], "sha256": checksum}
    review = name.read_bytes()
    files = {"r-community-review.json": review}
    if selection is not None:
        files["community-test-selection.json"] = canonical(selection)
    if cover_ids or selection is not None:
        files["community-cover-digests.json"] = canonical(covers)
    return files, {"controller_commit": approval["tools_commit"]}


def digest_endpoint(runtime):
    endpoint = urlsplit(runtime["clickhouse_url"])
    if (endpoint.scheme != "http" or endpoint.netloc != f"127.0.0.1:{endpoint.port}"
            or endpoint.path not in ("", "/") or endpoint.query or endpoint.fragment
            or not endpoint.port):
        raise Blocked("community_digest_test_endpoint")
    return endpoint.geturl()


def digest_collector(request, runtime, output):
    if runtime["collector_commit"] != request["commit_sha"]:
        raise Blocked("community_digest_collector_commit")
    binary = private_path(Path(runtime["collector"]))
    if not 0 < binary.stat().st_size <= MAX_TREE:
        raise Blocked("community_digest_collector_size")
    content = binary.read_bytes()
    if digest(content) != runtime["collector_sha256"]:
        raise Blocked("community_digest_collector_digest")
    executable = output / "rproject-collector"
    executable.write_bytes(content)
    executable.chmod(0o700)
    return executable


DIGEST_DATABASE = "Data_R_Community_Service"
DIGEST_TABLE = DIGEST_DATABASE + ".r_community_daily_digest"
DIGEST_LATEST = DIGEST_DATABASE + ".v_r_community_daily_digest_latest"


def digest_client_env(runtime, *, write=False):
    endpoint = digest_endpoint(runtime)
    user = "owned_digest_trial_writer" if write else "owned_digest_trial"
    secret = runtime["clickhouse_write_password"] if write else runtime["clickhouse_password"]
    return {**NO_ACTIONS, "CH_HOST": endpoint, "CH_USER": user, "CH_PASSWORD": secret,
            "CH_DATABASE": DIGEST_DATABASE, "CH_TIMEOUT": "20", "RPROJECT_CLICKHOUSE_QUERY_ATTEMPTS": "1"}


def build_community_digest(request, approval, output):
    """Run the existing digest collector against the local rehearsal endpoint."""
    runtime = approval["digest_runtime"]
    environment = {
        **digest_client_env(runtime),
        "R_COMMUNITY_DIGEST_SOURCE_TYPES": "community_forum,qna_feed,social_tag,fediverse_group,organization_social",
        "R_COMMUNITY_DIGEST_EXCLUDED_SOURCE_IDS": "mastodon:group:rstats",
    }
    executable = digest_collector(request, runtime, output)
    plan_path = output / "plan.json"
    rows_path = output / "rows.json"
    stdout_path = output / "collector.out"
    try:
        with stdout_path.open("xb") as stream:
            subprocess.run(
                ["/usr/bin/prlimit", "--fsize=16777216", "--", str(executable), "community-digest",
                 "--since-days", "7", "--items-per-digest", "80", "--missing-only=true",
                 "--latest-per-source=false", "--allow-fallback=true", "--dry-run=true",
                 "--insert-clickhouse=false", "--publish-kafka=true", "--plan-output", str(plan_path),
                 "--direct-rows-output", str(rows_path)],
                cwd=output, env=environment, stdin=subprocess.DEVNULL, stdout=stream,
                stderr=subprocess.DEVNULL, timeout=180, check=True,
            )
    except (OSError, subprocess.SubprocessError):
        raise Blocked("community_digest_collector_failed") from None
    plan = json.loads(plan_path.read_bytes())
    events = [json.loads(line) for line in stdout_path.read_bytes().splitlines() if line.startswith(b"{")]
    rows = json.loads(rows_path.read_bytes())
    files = {"community-digest-plan.json": canonical(plan), "community-digest-events.json": canonical(events),
             "community-digest-direct-rows.json": canonical(rows)}
    return files, {
        "collector_commit": request["commit_sha"], "collector_sha256": runtime["collector_sha256"],
        "mode": "deterministic-local-rehearsal",
    }


BUILD = {"notebook.preview": build_notebook, "community.review": build_community,
         "community.digest": build_community_digest,
         "editorial.prepare": build_mirtype}


@dataclass(frozen=True)
class Artifact:
    directory: Path
    manifest: dict
    zip_sha256: str
    manifest_sha256: str

    @classmethod
    def open(cls, directory):
        manifest_bytes = (directory / "manifest.json").read_bytes()
        manifest = json.loads(manifest_bytes)
        archive = (directory / "artifact.zip").read_bytes()
        if (len(archive) > MAX_TREE or digest(archive) != manifest["artifact_sha256"]
                or manifest["schema"] != "owned-publication.artifact.v1"):
            raise Blocked("artifact_digest_mismatch")
        return cls(directory, manifest, digest(archive), digest(manifest_bytes))

    def files(self):
        with ZipFile(self.directory / "artifact.zip") as archive:
            root = self.manifest["archive_root"] + "/"
            expected = self.manifest["files"]
            if sorted(archive.namelist()) != sorted(root + name for name in expected):
                raise Blocked("artifact_members")
            result = {}
            total = 0
            for name, sha in expected.items():
                member = archive.getinfo(root + name)
                total += member.file_size
                if total > MAX_TREE:
                    raise Blocked("artifact_uncompressed_limit")
                content = archive.read(member)
                if digest(content) != sha:
                    raise Blocked("artifact_member_digest")
                result[name] = content
            return result

    def evidence(self):
        return {"artifact_sha256": self.zip_sha256, "manifest_sha256": self.manifest_sha256,
                "document_sha256": self.manifest["files"].get("notebook-document.json"),
                "testgo_catalog_sha256": self.manifest["files"].get("testgo-catalog.json"),
                "storage_key": self.manifest["request_hash"], "runtime": self.manifest["runtime"],
                "verified": [{"kind": "owned_execution", "result": "pass"}]}


def materialize_artifact(jobs, job, approval):
    parent = jobs.root / "artifacts"
    parent.mkdir(mode=0o700, exist_ok=True)
    target = parent / job["job_id"]
    if target.is_dir():
        return Artifact.open(target)
    request = job["request"]
    with TemporaryDirectory(dir=parent) as temp:
        work = Path(temp)
        output = work / "artifact"
        output.mkdir()
        files, runtime = BUILD[request["job_type"]](request, approval, output)
        archive_root = request["content_ids"][0] if request["job_type"] == "notebook.preview" else "review"
        bundle = deterministic_zip(archive_root, files)
        manifest = {"schema": "owned-publication.artifact.v1", "request_hash": job["job_id"],
                    "repository": request["repository"], "commit_sha": request["commit_sha"],
                    "runtime": runtime, "archive_root": archive_root, "artifact_sha256": digest(bundle),
                    "files": {k: digest(v) for k, v in files.items()}}
        sealed = work / "sealed"
        sealed.mkdir(mode=0o700)
        (sealed / "artifact.zip").write_bytes(bundle)
        (sealed / "manifest.json").write_bytes(canonical(manifest))
        for member in sealed.iterdir():
            with member.open("rb") as stream:
                os.fsync(stream.fileno())
        sync_dir(sealed)
        os.rename(sealed, target)
        sync_dir(parent)
    return Artifact.open(target)


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def notebook_input(request, artifact):
    files = artifact.files()
    slug, = request["content_ids"]
    compiled = json.loads(files["input.json"])
    document = json.loads(files["notebook-document.json"])
    original = artifact.evidence()["document_sha256"]
    candidate = {"schema": "webr.owned-notebook-shadow.v1", "id": slug, "commit": request["commit_sha"],
                 "archive_sha256": artifact.zip_sha256, "document_sha256": original,
                 "published_at": slug[:10] + "T09:30:00+09:00"}
    document = prepared_document(document, compiled)
    checked = notebook.check_preview(candidate, compiled, document, (artifact.directory / "artifact.zip").read_bytes())
    return notebook.native_row(*checked), candidate


def stage_notebook(jobs, key, job):
    if job["request"]["job_type"] != "notebook.preview" or job["checkpoint"] not in {"validated", "test_verified"}:
        raise Blocked("notebook_staging_prerequisite")
    receipt = verify_receipt(key, job["receipt"])["evidence"]
    artifact = Artifact.open(jobs.root / "artifacts" / job["job_id"])
    if any(receipt[name] != artifact.evidence()[name] for name in ("artifact_sha256", "manifest_sha256", "testgo_catalog_sha256")):
        raise Blocked("notebook_staging_digest")
    notebook_input(job["request"], artifact)
    stage = jobs.root / "testgo-staging"
    stage.mkdir(mode=0o700, exist_ok=True)
    target = stage / (job["job_id"] + ".json")
    content = artifact.files()["testgo-catalog.json"]
    with TemporaryDirectory(dir=stage) as temp:
        staging = Path(temp) / "catalog.json"
        staging.write_bytes(content)
        with staging.open("rb") as stream:
            os.fsync(stream.fileno())
        try:
            os.link(staging, target)
            sync_dir(stage)
        except FileExistsError:
            if private_path(target).read_bytes() != content:
                raise Blocked("notebook_staging_conflict") from None
    return {"catalog": str(target), "sha256": digest(content), "scope": "testgo-only"}


def verify_notebook(request, _approval, artifact):
    row, _candidate = notebook_input(request, artifact)
    path = f"/webr/notebook/view/{row['uuid_share']}/"
    try:
        if not notebook.public_response(notebook.TESTGO + "/community/notebook/"):
            raise ValueError("missing list")
        listing = json.loads(notebook.public_response(notebook.TESTGO + "/blank/ajax_board/get_article_list/", {
            "tag": "notebook", "page": 1, "page_size": 20,
        }))
        if (listing.get("ok") is False or any(listing.get(k) for k in ("pending", "partial", "partial_sections"))
                or sum(entry.get("url") == path and entry.get("title") == row["title"]
                       for entry in listing.get("list", {}).values()) != 1):
            raise ValueError("missing or repeated Notebook in list")
        notebook.require_testgo(row)
    except (OSError, ValueError, KeyError, TypeError):
        raise Blocked("notebook_testgo_readback") from None
    return {"origin": notebook.TESTGO, "checks": ["list", "title_search", "detail", "r_output", "sitemap"],
            "url": notebook.TESTGO + path}


def verify_l0(drafts, root):
    for draft in drafts:
        if draft["publication_gate"] != "owner_readback_required":
            raise Blocked("community_l0_required")
        for source in draft["sources"]:
            receipt = source.get("l0") or {}
            sha = receipt.get("payload_sha256")
            capture = receipt.get("capture_id", "")
            if (receipt.get("coverage") != "full_original" or not matches(HEX, sha)
                    or not re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", capture)):
                raise Blocked("community_l0_required")
            try:
                inbound = json.loads(private_path(root / "inbound" / (capture + ".json")).read_bytes())
                object_path = inbound["object_path"]
                expected = {key: receipt[key] for key in ("capture_id", "source_item_id", "observed_at", "capture_class")}
                if (inbound["status"] != 200 or inbound["payload_sha256"] != sha
                        or any(inbound.get(key) != value for key, value in expected.items())
                        or inbound["url"] != source["url"] and receipt["source_item_id"] != source["url"]
                        or not re.fullmatch(rf"l0/{sha}\.(?:html|json|xml|pdf)", object_path)):
                    raise Blocked("community_l0_identity")
                body = private_path(root / object_path).read_bytes()
                if digest(body) != sha or len(body) != inbound["payload_bytes"]:
                    raise Blocked("community_l0_bytes")
            except (OSError, KeyError, ValueError):
                raise Blocked("community_l0_readback") from None


def community_input(request, approval, artifact):
    files = artifact.files()
    if "community-test-selection.json" not in files:
        raise Blocked("community_selection_missing")
    selection = json.loads(files["community-test-selection.json"])
    ids = selection["community_uuids"]
    covers = selection["existing_workshop_cover_ids"]
    held = selection["excluded_unverified_community_uuids"]
    if (set(request["content_ids"]) != set(ids + covers) or set(ids + covers) & set(held)
            or len(set(ids + covers)) != len(ids + covers)
            or selection.get("scope") != "TEST only; validated content selection for the owner publisher, not a native deployment trigger or acknowledgment"):
        raise Blocked("community_selection_identity")
    drafts = {row["uuid"]: row for row in json.loads(files["r-community-review.json"])["drafts"]}
    if any(uid not in drafts for uid in ids):
        raise Blocked("community_selection_not_reviewed")
    if set(json.loads(files["community-cover-digests.json"])) != set(covers):
        raise Blocked("community_selection_cover_mismatch")
    verify_l0([drafts[uid] for uid in ids], Path(approval["archive_root"]))
    return selection


def verify_community(request, approval, artifact):
    selection = community_input(request, approval, artifact)
    repo, rev = Path(approval["repository_path"]), request["commit_sha"]
    with TemporaryDirectory() as temp:
        scratch = Path(temp)
        tools = community_review_inputs(repo, rev, approval["tools_commit"], scratch,
                                        ("verify_testgo.py", "inventory.py", "prepare.py"),
                                        selection["existing_workshop_cover_ids"])
        path = scratch / "selection.json"
        path.write_bytes(canonical(selection))
        try:
            result = json.loads(command([sys.executable, "-B", str(tools / "verify_testgo.py"), str(path)],
                                        timeout=150))
        except (ValueError, Blocked):
            raise Blocked("community_testgo_readback") from None
    if (result["verified_community_uuids"] != selection["community_uuids"]
            or result["verified_cover_ids"] != selection["existing_workshop_cover_ids"]):
        raise Blocked("community_testgo_identity")
    selected_ids = set(selection["community_uuids"])
    reviewed = json.loads(artifact.files()["r-community-review.json"])["drafts"]
    expected_locales = {
        row["uuid"]: {lang: digest(canonical(text)) for lang, text in row["locales"]["variants"].items()}
        for row in reviewed if row["uuid"] in selected_ids and row.get("locales")
    }
    if result.get("verified_article_locales", {}) != expected_locales:
        raise Blocked("community_testgo_locale_proof")
    checks = ["list", "title_search", "detail", "covers", "sitemap"]
    if expected_locales:
        checks.append("localized_html")
    return {"origin": notebook.TESTGO, "checks": checks,
            "generation": result["community_authority"], "ids": request["content_ids"],
            "article_locale_sha256": expected_locales}


def verify_mirtype(request, approval, artifact):
    module, selected = mirtype_artifact_selection(request, approval, artifact)
    checks, notice = selected["checks"], selected["notice"]
    generation = module.release_id(request["commit_sha"], approval["transform"])
    try:
        module.verify_release(checks, notice, generation)
        visible = module.page("/notices/")[0]
        if visible != generation:
            raise Blocked("mirtype_serving_generation")
    except (RuntimeError, OSError, ValueError, KeyError):
        raise Blocked("mirtype_test_readback") from None
    checks_performed = ["list", "detail", "generation"]
    if any(exercise.get("native_illustration") or (exercise.get("article") or {}).get("illustration")
           for _row, exercise in checks):
        checks_performed.append("selected_media")
    if any(exercise.get("supplement") for _row, exercise in checks):
        checks_performed.append("localized_supplement")
    if notice:
        checks_performed += ["notice_sitemap", "daily_statistics"]
    return {"origin": module.HOST, "checks": checks_performed,
            "selected_languages": sorted({row["language"] for row, _ in checks}), "generation": generation}


def read_mirtype_native_receipt(environment):
    state = MIRTYPE_PUBLICATION_STATE / f"mirtype-{environment}-publication"
    if (state / "pending.json").exists() or not (state / "verified.json").is_file():
        return None
    body = private_path(state / "verified.json").read_bytes()
    receipt = strict_json(body)
    ids = receipt.get("verified_ids") if isinstance(receipt, dict) else None
    if (not isinstance(ids, list) or not all(matches(ID, item) for item in ids)
            or len(set(ids)) != len(ids) or not matches(GIT_SHA1, receipt.get("source"))
            or not matches(HEX, receipt.get("generation"))):
        raise Blocked("mirtype_native_receipt_invalid")
    return receipt, digest(body)


def read_mirtype_production(request, approval, artifact, evidence):
    generation = request["expected_generation"]
    source = request["commit_sha"]
    selection = strict_json(artifact.files()["mirtype-test-selection.json"])
    descriptor = selection["request"]
    if descriptor.get("source") != source or descriptor.get("publication_stream") != "dot-daily":
        raise Blocked("mirtype_production_selection")
    if evidence["test_readback"].get("generation") != generation:
        raise Blocked("mirtype_production_generation_binding")
    ids = sorted(row["id"] for row, _ in selection["checks"])
    notice = selection["notice"]["id"] if selection["notice"] else None
    if sorted(ids + ([notice] if notice else [])) != request["content_ids"]:
        raise Blocked("mirtype_production_selection")

    def exact(receipt):
        return (receipt.get("source") == source and receipt.get("generation") == generation
                and sorted(receipt["verified_ids"]) == ids and receipt.get("verified_notice") == notice)

    test = read_mirtype_native_receipt("test")
    if test is None:
        return None
    if not exact(test[0]):
        raise Blocked("mirtype_production_test_receipt_changed")
    production = read_mirtype_native_receipt("production")
    if production is None or production[0]["source"] != source:
        return None
    if not exact(production[0]):
        raise Blocked("mirtype_production_native_receipt_mismatch")
    controller = load_mirtype(approval)
    if controller.release_id(source, approval["transform"]) != generation:
        raise Blocked("mirtype_production_generation_binding")
    try:
        origins = (MIRTYPE_TEST_ORIGIN, *MIRTYPE_PRODUCTION_ORIGINS)
        if any(controller.page("/notices/", origin=origin)[0] != generation for origin in origins):
            raise Blocked("mirtype_production_public_generation_mismatch")
    except (RuntimeError, OSError, ValueError, KeyError):
        raise Blocked("mirtype_production_public_readback") from None
    if (read_mirtype_native_receipt("test") != test
            or read_mirtype_native_receipt("production") != production):
        return None
    return {"mode": "native-production-readback", "source_commit": source, "generation": generation,
            "origins": list(MIRTYPE_PRODUCTION_ORIGINS), "native_test_receipt_sha256": test[1],
            "native_production_receipt_sha256": production[1], "content_ids": request["content_ids"]}


def verify_community_digest(request, _approval, artifact):
    files = artifact.files()
    plan = json.loads(files["community-digest-plan.json"])
    events = json.loads(files["community-digest-events.json"])
    records = plan["records"]
    ids = [record["digest_id"] for record in records]
    if (plan["record_count"] != len(ids) or plan["digest_ids"] != ids or len(ids) != len(set(ids))
            or len(events) != len(ids)):
        raise Blocked("community_digest_plan_mismatch")
    rows = json.loads(files["community-digest-direct-rows.json"])
    if not isinstance(rows, list) or len(rows) != len(ids):
        raise Blocked("community_digest_direct_rows_mismatch")
    for record, event, row in zip(records, events, rows, strict=True):
        payload = json.loads(event["payload"])
        group = ("digest_date", "source_type", "source_id", "source_name", "platform")
        identity = "sha256:" + digest("\n".join(record[field] for field in group).encode())
        digest_uuid = str(UUID(hex=digest(identity.encode())[:32]))
        if (event["event_type"] != "r.community.daily_digest.v1" or event["source"] != record["source_id"]
                or payload["payload_schema"] != "r_community_daily_digest_v1"
                or record["digest_id"] != identity or record["digest_uuid"] != digest_uuid
                or digest(event["payload"].encode()) != event["payload_hash"]
                or any(payload[field] != record[field] for field in
                       (*group, "digest_id", "digest_uuid", "item_count"))
                or payload["collection_status"] != record["generation_status"]
                or not 1 <= payload["deduped_item_count"] == len(payload["source_items"]) <= min(80, record["item_count"])
                or not payload["title"].strip() or not payload["summary"].strip()):
            raise Blocked("community_digest_event_mismatch")
        fields = (*group, "digest_id", "digest_uuid", "source_url", "title", "summary", "item_count",
                  "deduped_item_count", "model", "prompt_hash", "payload_hash")
        if (any(row[field] != payload[field] for field in fields)
                or row["generation_status"] != payload["collection_status"]
                or json.loads(row["source_items_json"]) != payload["source_items"]
                or row["active"] != 1 or type(row["version"]) is not int or row["version"] <= 0
                or row["created_at"] != datetime.fromisoformat(payload["generated_at"]).strftime("%Y-%m-%d %H:%M:%S")
                or row["updated_at"] < row["created_at"]):
            raise Blocked("community_digest_direct_rows_mismatch")
    return {"run_key": request["run_key"], "checks": ["native_plan", "digest_identity", "event_payload", "direct_rows"],
            "digest_ids": ids, "generated_count": len(ids), "database_write": False,
            "apply_parent": digest(canonical({"expected_absent_digest_ids": sorted(ids)}))}


class NoDigestRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


def read_digest_rows(runtime, rows, *, visible=False):
    fields = ("digest_id", "digest_uuid", "title", "summary", "payload_hash")
    if not visible:
        fields += ("active",)
    expected = {r["digest_id"]: {key: r[key] for key in fields} for r in rows}
    ids = ",".join("'" + value + "'" for value in expected)
    if not all(re.fullmatch(r"sha256:[a-f0-9]{64}", value) for value in expected):
        raise Blocked("community_digest_invalid_digest_id")
    columns = ", ".join("toString(digest_uuid) AS digest_uuid" if key == "digest_uuid" else key for key in fields)
    table = DIGEST_LATEST if visible else DIGEST_TABLE
    statement = f"SELECT {columns} FROM {table} WHERE digest_id IN ({ids}) LIMIT {len(rows) + 1} FORMAT JSONEachRow"
    endpoint = digest_endpoint(runtime)
    request = Request(endpoint, data=statement.encode(), headers={"Content-Type": "text/plain; charset=utf-8"})
    password = b64encode(("owned_digest_trial:" + runtime["clickhouse_password"]).encode()).decode()
    request.add_unredirected_header("Authorization", "Basic " + password)
    try:
        opener = build_opener(ProxyHandler({}), NoDigestRedirect())
        with opener.open(request, timeout=20) as response:
            raw = response.read(16 * 1024 * 1024 + 1)
        if len(raw) > 16 * 1024 * 1024:
            raise ValueError("row readback exceeded limit")
        actual = [json.loads(line) for line in raw.splitlines()]
    except (OSError, ValueError):
        raise Blocked("community_digest_storage_readback_failed") from None
    confirmed = set()
    for row in actual:
        uid = row["digest_id"]
        if uid in confirmed or row != expected.get(uid):
            raise Blocked("community_digest_storage_identity_conflict")
        confirmed.add(uid)
    return confirmed


def insert_digest_rows(request, runtime, rows):
    if not rows:
        return
    with TemporaryDirectory() as temp:
        executable = digest_collector(request, runtime, Path(temp))
        environment = digest_client_env(runtime, write=True)
        for row in rows:
            try:
                subprocess.run([str(executable), "community-digest-test-apply"],
                               env=environment, input=canonical(row), stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL, timeout=25, check=True)
            except (OSError, subprocess.SubprocessError):
                raise Blocked("community_digest_write_unconfirmed") from None


VERIFY = {"notebook.preview": verify_notebook, "community.review": verify_community,
          "community.digest": verify_community_digest,
          "editorial.prepare": verify_mirtype}


def approval_for(approvals, request):
    kind = SOURCE_JOB.get(request["job_type"], request["job_type"])
    fields = ("app", "repository", "commit_sha", "content_ids")
    selected = [a for a in approvals if a.get("job_type") == kind
                and all(a.get(k) == request[k] for k in fields)
                and (a.get("run_key") == request["run_key"]
                     or kind == "community.digest" and a.get("run_key") == "daily")]
    if len(selected) != 1:
        raise Blocked("owner_selection_missing")
    approval = selected[0]
    exact_repo(approval["repository_path"], request["repository"], request["commit_sha"])
    return approval


def handoff_payload(request, approval, artifact):
    """Build the existing publisher's test input, without enabling native writes."""
    kind = request["job_type"]
    if kind == "notebook.publish":
        row, source = notebook_input(request, artifact)
        return {"publisher": "publish_webr_editorial_notebook", "scope": "test-only",
                "source": source, "native_row_sha256": digest(canonical(row)), "id": row["uuid"]}
    if kind == "community.publish":
        selection = community_input(request, approval, artifact)
        return {"publisher": "r-community-test-publication-selection", "scope": "test-only",
                "selection": selection, "source_commit": request["commit_sha"]}
    module, _checks, _notice, selection = mirtype_selection(request, approval)
    return {"publisher": "publish_test_queue", "scope": "test-only", "selection": selection,
            "release_generation": module.release_id(request["commit_sha"], approval["transform"])}


class Worker:
    def __init__(self, jobs, keys, approvals, verifier=None):
        self.jobs, self.keys, self.approvals = jobs, keys, approvals
        self.verifier = VERIFY if verifier is None else verifier
        self.proof_scope = "live-test" if verifier is None else "isolated-test"

    def readback(self, request, approval, artifact):
        kind = SOURCE_JOB.get(request["job_type"], request["job_type"])
        proof = self.verifier[kind](request, approval, artifact)
        return {**proof, "scope": self.scope_for(kind)}

    def scope_for(self, kind):
        return "isolated-test" if kind == "community.digest" else self.proof_scope

    def artifact_for(self, request, key):
        previous = verify_receipt(key, self.jobs.evidence(request))
        evidence = previous["evidence"]
        kind = SOURCE_JOB[request["job_type"]]
        if (previous["stage"] != "test_verified" or
                evidence.get("test_readback", {}).get("scope") != self.scope_for(kind) or
                any(evidence.get(name) != request[name] for name in ("artifact_sha256", "manifest_sha256"))):
            raise Blocked("test_proof_digest_mismatch")
        artifact = Artifact.open(self.jobs.root / "artifacts" / previous["job_id"])
        if (artifact.zip_sha256 != request["artifact_sha256"] or artifact.manifest_sha256 != request["manifest_sha256"]
                or artifact.manifest["request_hash"] != previous["job_id"]
                or artifact.manifest["commit_sha"] != request["commit_sha"]):
            raise Blocked("artifact_proof_mismatch")
        return artifact, evidence

    def run(self, job_id, *, retry=False):
        lock = self.jobs.lock(job_id)
        if lock is None:
            return None
        with lock:
            job = self.jobs.get(job_id)
            request = job["request"]
            kind = request["job_type"]
            if (job["state"] in {"blocked", "failed"} and not retry or job["state"] == "live_verified"
                    or job["state"] == "test_verified" and kind not in SOURCE_JOB):
                return job
            try:
                approval = approval_for(self.approvals, request)
                key = self.keys[request["app"]]
                if (kind == "community.review" and approval.get("selection_path") and job["checkpoint"] == "validated"
                        and verify_receipt(key, job["receipt"])["evidence"].get("review_only") is True):
                    # The signed review-only bytes cannot carry a later approved selection.
                    return {**job, "reason": "community_selection_requires_new_commit"}
                if job["checkpoint"] == "queued":
                    job = self.jobs.advance(job, "running")
                elif job["state"] in {"blocked", "failed"}:
                    job = self.jobs.advance(job, job["checkpoint"])
                if kind in SOURCE_JOB:
                    return self.publish(job, key, approval)
                return self.prepare(job, key, approval)
            except Blocked as error:
                return self.jobs.advance(self.jobs.get(job_id), "blocked", reason=str(error))
            except (OSError, ValueError, KeyError, RuntimeError, BadZipFile):
                return self.jobs.advance(self.jobs.get(job_id), "failed", reason="owner_execution_invalid")

    def prepare(self, job, key, approval):
        artifact = materialize_artifact(self.jobs, job, approval)
        evidence = artifact.evidence()
        if (artifact.manifest["request_hash"] != job["job_id"]
                or artifact.manifest["commit_sha"] != job["request"]["commit_sha"]):
            raise Blocked("artifact_proof_mismatch")
        review_only = (job["request"]["job_type"] == "community.review"
                       and not approval.get("selection_path"))
        if review_only:
            evidence["review_only"] = True
        if job["checkpoint"] == "running":
            job = self.jobs.advance(job, "validated", signed_receipt(key, job, "validated", evidence))
        else:
            previous = verify_receipt(key, job["receipt"])["evidence"]
            if any(previous.get(name) != evidence[name] for name in ("artifact_sha256", "manifest_sha256")):
                raise Blocked("artifact_proof_mismatch")
        if review_only:
            return job
        if job["request"]["job_type"] == "editorial.prepare" and approval.get("native_test_stage_approved") is True:
            native = stage_mirtype_test(job["request"], approval, artifact)
            if native is None:
                return job
            evidence["native_test_stage"] = native
        readback = self.readback(job["request"], approval, artifact)
        evidence["test_readback"] = readback
        return self.jobs.advance(job, "test_verified", signed_receipt(key, job, "test_verified", evidence))

    def publish(self, job, key, approval):
        if job["request"]["job_type"] == "community.digest.apply":
            return self.apply_community_digest(job, key, approval)
        if job["request"]["job_type"] == MIRTYPE_PRODUCTION_READBACK:
            return self.observe_mirtype_production(job, key, approval)
        if not approval.get("shadow_handoff_approved"):
            raise Blocked("shadow_handoff_not_approved")
        request = job["request"]
        artifact, evidence = self.artifact_for(request, key)
        if job["checkpoint"] == "running":
            job = self.jobs.advance(job, "validated", signed_receipt(key, job, "validated", evidence))
        if job["checkpoint"] in {"validated", "test_verified"}:
            # There has been no handoff yet. Check the active TEST selection before committing one.
            evidence = {**evidence, "test_readback": self.readback(request, approval, artifact)}
            if job["checkpoint"] == "validated":
                job = self.jobs.advance(job, "test_verified", signed_receipt(key, job, "test_verified", evidence))
            payload = handoff_payload(request, approval, artifact)
            payload.update(artifact_sha256=artifact.zip_sha256, manifest_sha256=artifact.manifest_sha256)
            result = self.jobs.shadow_handoff(request, payload, approval["shadow_parent_generation"])
            evidence["handoff"] = {**result, "mode": "test-shadow", "publisher": payload["publisher"]}
            job = self.jobs.advance(job, "applied", signed_receipt(key, job, "applied", evidence))
        applied = verify_receipt(key, job["receipt"])
        effective = applied["evidence"]
        handoff = effective.get("handoff")
        if (applied["job_id"] != job["job_id"] or applied["stage"] != "applied"
                or not isinstance(handoff, dict) or handoff.get("mode") != "test-shadow"
                or any(effective.get(name) != request[name] for name in ("artifact_sha256", "manifest_sha256"))
                or effective.get("test_readback", {}).get("scope") != self.scope_for(SOURCE_JOB[request["job_type"]])):
            raise Blocked("shadow_handoff_receipt_mismatch")
        # A shadow handoff writes only the local lane. Its readback comes from that lane.
        self.jobs.verify_shadow_handoff(request, handoff)
        return self.jobs.advance(job, "live_verified", signed_receipt(key, job, "live_verified", effective))

    def observe_mirtype_production(self, job, key, approval):
        request = job["request"]
        artifact, evidence = self.artifact_for(request, key)
        if job["checkpoint"] == "running":
            job = self.jobs.advance(job, "validated", signed_receipt(key, job, "validated", evidence))
        if job["checkpoint"] == "validated":
            job = self.jobs.advance(job, "test_verified", signed_receipt(key, job, "test_verified", evidence))
        if job["checkpoint"] == "test_verified":
            observed = read_mirtype_production(request, approval, artifact, evidence)
            if observed is None:
                return job
            evidence = {**evidence, "production_readback": observed}
            job = self.jobs.advance(job, "applied", signed_receipt(key, job, "applied", evidence))
        applied = verify_receipt(key, job["receipt"])
        proof = applied["evidence"].get("production_readback", {})
        if (applied["stage"] != "applied" or applied["job_id"] != job["job_id"]
                or proof.get("mode") != "native-production-readback"
                or proof.get("source_commit") != request["commit_sha"]
                or proof.get("generation") != request["expected_generation"]
                or proof.get("content_ids") != request["content_ids"]
                or proof.get("origins") != list(MIRTYPE_PRODUCTION_ORIGINS)):
            raise Blocked("mirtype_production_receipt_mismatch")
        return self.jobs.advance(job, "live_verified", signed_receipt(key, job, "live_verified", applied["evidence"]))

    def apply_community_digest(self, job, key, approval):
        runtime = approval["digest_runtime"]
        if runtime.get("apply_test_approved") is not True or [name for _, name in socket.if_nameindex()] != ["lo"]:
            raise Blocked("community_digest_isolated_write_not_approved")
        request = job["request"]
        artifact, evidence = self.artifact_for(request, key)
        if artifact.manifest["runtime"]["collector_sha256"] != runtime["collector_sha256"]:
            raise Blocked("community_digest_collector_digest")
        if request["expected_parent_generation"] != evidence["test_readback"]["apply_parent"]:
            raise Blocked("expected_parent_generation_conflict")
        rows = json.loads(artifact.files()["community-digest-direct-rows.json"])
        if not rows:
            raise Blocked("community_digest_apply_empty")

        writer = self.jobs.lock("community-digest-test-writer")
        if writer is None:
            return job
        with writer:
            if job["checkpoint"] == "running":
                job = self.jobs.advance(job, "validated", signed_receipt(key, job, "validated", evidence))
            if job["checkpoint"] == "validated":
                if read_digest_rows(runtime, rows):
                    raise Blocked("expected_parent_generation_conflict")
                job = self.jobs.advance(job, "test_verified", signed_receipt(key, job, "test_verified", evidence))
            ids = {row["digest_id"] for row in rows}
            if job["checkpoint"] == "test_verified":
                confirmed = read_digest_rows(runtime, rows)
                insert_digest_rows(request, runtime, [row for row in rows if row["digest_id"] not in confirmed])
                if read_digest_rows(runtime, rows) != ids:
                    raise Blocked("community_digest_storage_incomplete")
                evidence["database_readback"] = {"scope": "isolated-test", "digest_ids": sorted(ids),
                                                 "table": DIGEST_TABLE, "verified_count": len(ids)}
                job = self.jobs.advance(job, "applied", signed_receipt(key, job, "applied", evidence))
            if read_digest_rows(runtime, rows, visible=True) != ids:
                raise Blocked("community_digest_visibility_incomplete")
            effective = verify_receipt(key, job["receipt"])["evidence"]
            effective["database_readback"]["visibility_view"] = DIGEST_LATEST
            return self.jobs.advance(job, "live_verified", signed_receipt(key, job, "live_verified", effective))


def scheduled_requests(path, now=None):
    """Use the existing KST slots from the contract, with an owner-pinned source list."""
    now = datetime.now(timezone.utc) if now is None else now
    for raw in json.loads(private_path(path).read_bytes()):
        req = normalize(raw)
        if datetime.fromisoformat(req["run_key"]) <= now:
            yield req


def discover_mirtype(approvals, now):
    """Discover the native TEST selection at its original, owner-approved KST slot."""
    if not isinstance(approvals, list) or not all(isinstance(entry, dict) for entry in approvals):
        raise Blocked("mirtype_owner_approval_invalid")
    eligible = [entry for entry in approvals if (entry.get("app"), entry.get("job_type")) ==
                ("mirtype", "editorial.prepare")]
    if not eligible:
        return None
    if not all(isinstance(entry.get("repository_path"), str) and entry["repository_path"]
               and entry.get("repository") == MIRTYPE_REPOSITORY for entry in eligible):
        raise Blocked("mirtype_owner_approval_invalid")
    repos = {entry["repository_path"] for entry in eligible}
    if len(repos) != 1:
        raise Blocked("mirtype_owner_repository_ambiguous")
    repo, = repos
    exact_repo_origin(repo, MIRTYPE_REPOSITORY)
    main_ref = "refs/heads/main"
    remote = git(repo, "-c", "core.sshCommand=/usr/bin/ssh -o BatchMode=yes -o StrictHostKeyChecking=yes",
                 "ls-remote", "--refs", "origin", main_ref).split()
    if (len(remote) != 2 or remote[1] != main_ref.encode()
            or not matches(GIT_SHA1, remote[0].decode("ascii", errors="replace"))):
        raise Blocked("mirtype_main_unavailable")
    main = remote[0].decode("ascii")
    exact_repo(repo, MIRTYPE_REPOSITORY, main)
    current = strict_json(source_file(repo, main, MIRTYPE_SELECTION))
    if (not isinstance(current, dict) or current.get("schema") != "mirtype.test-publication.v1"
            or not matches(GIT_SHA1, current.get("source"))):
        raise Blocked("mirtype_current_review")
    selected = [entry for entry in eligible if entry.get("commit_sha") == current["source"]]
    if len(selected) != 1:
        raise Blocked("mirtype_current_owner_selection_missing_or_ambiguous")
    approved, = selected
    selector = approved.get("selector_commit")
    if not matches(GIT_SHA1, selector):
        raise Blocked("mirtype_selector_invalid")
    exact_repo(repo, MIRTYPE_REPOSITORY, selector)
    git(repo, "merge-base", "--is-ancestor", selector, main)
    git(repo, "merge-base", "--is-ancestor", current["source"], selector)
    if strict_json(source_file(repo, selector, MIRTYPE_SELECTION)) != current:
        raise Blocked("mirtype_selector_changed")
    request = normalize({
        "schema": REQUEST_SCHEMA, "app": "mirtype", "job_type": "editorial.prepare",
        "target_environment": "test", "repository": MIRTYPE_REPOSITORY, "commit_sha": current["source"],
        "run_key": approved.get("run_key"), "content_ids": approved.get("content_ids"),
        "idempotency_key": f"mirtype-editorial:{current['source']}",
    })
    approval_for(approvals, request)
    return request if datetime.fromisoformat(request["run_key"]) <= now else None


def discover_mirtype_production(prepared, approval, key):
    if prepared["state"] != "test_verified":
        return None
    receipt = verify_receipt(key, prepared["receipt"])
    evidence = receipt["evidence"]
    readback = evidence.get("test_readback", {})
    if (receipt["job_id"] != prepared["job_id"] or receipt["stage"] != "test_verified"
            or readback.get("scope") != "live-test" or readback.get("origin") != MIRTYPE_TEST_ORIGIN
            or not matches(HEX, readback.get("generation"))):
        raise Blocked("mirtype_production_signed_test_receipt")
    source = prepared["request"]
    descriptor = strict_json(source_file(approval["repository_path"], approval["selector_commit"], MIRTYPE_SELECTION))
    if descriptor.get("publication_stream") != "dot-daily":
        return None
    return normalize({**source, "job_type": MIRTYPE_PRODUCTION_READBACK, "target_environment": "production",
                      "idempotency_key": f"mirtype-production:{source['commit_sha']}",
                      "artifact_sha256": evidence["artifact_sha256"],
                      "manifest_sha256": evidence["manifest_sha256"], "expected_generation": readback["generation"]})


def discover_community_digest(approvals, now):
    if not isinstance(approvals, list) or not all(isinstance(a, dict) for a in approvals):
        raise Blocked("community_digest_owner_approval_invalid")
    slot = now.astimezone(ZoneInfo("Asia/Seoul")).replace(hour=16, minute=51, second=0, microsecond=0)
    if now < slot:
        return None
    eligible = [a for a in approvals if a.get("job_type") == "community.digest" and a.get("run_key") == "daily"]
    if not eligible:
        return None
    if len(eligible) != 1:
        raise Blocked("community_digest_selection_ambiguous")
    approved, = eligible
    request = normalize({
        "schema": REQUEST_SCHEMA, "app": approved.get("app"), "job_type": "community.digest",
        "target_environment": "testgo", "run_key": slot.isoformat(),
        "repository": approved.get("repository"), "commit_sha": approved.get("commit_sha"),
        "content_ids": approved.get("content_ids"), "idempotency_key": f"community-digest:{slot.date().isoformat()}",
    })
    approval_for(approvals, request)
    return request


def discover_community_digest_application(approvals, prepared, keys):
    if prepared["state"] != "test_verified":
        return None
    request = prepared["request"]
    approved = approval_for(approvals, request)
    if approved["digest_runtime"].get("apply_test_approved") is not True:
        return None
    if [name for _, name in socket.if_nameindex()] != ["lo"]:
        raise Blocked("community_digest_isolated_write_not_approved")
    verified = verify_receipt(keys[request["app"]], prepared["receipt"])
    evidence = verified["evidence"]
    readback = evidence["test_readback"]
    if (verified["stage"] != "test_verified" or verified["job_id"] != prepared["job_id"]
            or readback["scope"] != "isolated-test"):
        raise Blocked("test_verification_missing")
    if not readback["digest_ids"]:
        return None
    return normalize({
        **request, "job_type": "community.digest.apply",
        "idempotency_key": f"community-digest-apply:{request['run_key'][:10]}",
        "artifact_sha256": evidence["artifact_sha256"], "manifest_sha256": evidence["manifest_sha256"],
        "expected_parent_generation": readback["apply_parent"],
    })


def read_notebook_pull(number, token=None):
    url = f"https://api.github.com/repos/statground/web-r_contents/pulls/{number}"
    limit = 256 * 1024
    query = Request(url, headers={"Accept": "application/vnd.github+json",
                                  "User-Agent": "owned-notebook-discovery"})
    if token:
        query.add_unredirected_header("Authorization", "Bearer " + token)
    try:
        with urlopen(query, timeout=12) as response:
            if response.status != 200 or response.url != url:
                raise Blocked("notebook_pull_request_unavailable")
            data = response.read(limit + 1)
        if len(data) > limit:
            raise Blocked("notebook_pull_request_too_large")
        return json.loads(data)
    except (OSError, ValueError):
        raise Blocked("notebook_pull_request_unavailable") from None


def fetch_notebook_head(repo, repository, number, commit):
    exact_repo_origin(repo, repository)
    ref = f"refs/pull/{number}/head"
    # Retain exact Git objects without moving the owner's checkout or local branch.
    git(repo, "-c", "core.sshCommand=/usr/bin/ssh -o BatchMode=yes -o StrictHostKeyChecking=yes",
        "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "--no-auto-maintenance", "origin", ref)
    if git(repo, "ls-remote", "--exit-code", "--refs", "origin", ref).decode().split() != [commit, ref]:
        raise Blocked("notebook_pull_request_head_changed")
    exact_repo(repo, repository, commit)


def discover_notebook(approvals, fetch_pull, now, *, fetch_source=fetch_notebook_head):
    """Submit only a due, owner-approved preview, using Git and PR metadata."""
    if not isinstance(approvals, list) or not all(isinstance(a, dict) for a in approvals):
        raise Blocked("notebook_owner_approval_invalid")
    slot = now.astimezone(ZoneInfo("Asia/Seoul")).replace(hour=9, minute=30, second=0, microsecond=0)
    if now < slot:
        return None
    current = [a for a in approvals if a.get("job_type") == "notebook.preview"
               and a.get("run_key") == slot.isoformat() and "pull_request" in a]
    if not current:
        return None
    if len(current) != 1:
        raise Blocked("notebook_due_selection_ambiguous")
    approved, = current
    number = approved["pull_request"]
    repository = "statground/web-r_contents"
    if type(number) is not int or number <= 0:
        raise Blocked("notebook_pull_request_identity")
    request = normalize({"schema": REQUEST_SCHEMA, "app": approved.get("app"),
                         "job_type": "notebook.preview", "target_environment": "testgo",
                         "run_key": slot.isoformat(), "repository": approved.get("repository"),
                         "commit_sha": approved.get("commit_sha"), "content_ids": approved.get("content_ids"),
                         "idempotency_key": "notebook-preview:" + digest(
                             canonical([slot.isoformat(), approved.get("commit_sha"), approved.get("content_ids")]))})
    slug, = request["content_ids"]
    if not matches(ID, slug) or not slug.startswith(slot.date().isoformat() + "-"):
        raise Blocked("notebook_pull_request_identity")
    pr = fetch_pull(number)
    try:
        eligible = (pr["number"] == number and pr["state"] == "open" and pr["draft"] is False
                    and pr["base"]["ref"] == "main" and pr["base"]["repo"]["full_name"] == repository
                    and pr["head"]["repo"]["full_name"] == repository
                    and pr["head"]["ref"] == "dot/notebook-" + slug
                    and pr["head"]["sha"] == request["commit_sha"])
    except (KeyError, TypeError):
        eligible = False
    if not eligible:
        raise Blocked("notebook_pull_request_head_changed")
    fetch_source(Path(approved["repository_path"]), repository, number, request["commit_sha"])
    return request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--credentials", required=True, type=Path)
    parser.add_argument("--approvals", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--once", action="store_true")
    mode.add_argument("--retry", metavar="JOB")
    mode.add_argument("--submit-due", type=Path)
    mode.add_argument("--stage-notebook", metavar="JOB")
    mode.add_argument("--discover-notebook", action="store_true")
    mode.add_argument("--discover-community-digest", action="store_true")
    mode.add_argument("--discover-mirtype", action="store_true")
    parser.add_argument("--github-token-file", type=Path)
    args = parser.parse_args()
    if args.github_token_file and not args.discover_notebook:
        parser.error("--github-token-file is only used by --discover-notebook")
    os.umask(0o077)
    creds = Credentials(json.loads(private_path(args.credentials).read_bytes()))
    jobs = Jobs(args.state)
    if args.stage_notebook is not None:
        job = jobs.get(args.stage_notebook) if matches(HEX, args.stage_notebook) else None
        if job is None:
            parser.error("unknown job")
        print(canonical(stage_notebook(jobs, creds.keys["webr"], job)).decode())
        return
    if args.submit_due is not None:
        for request in scheduled_requests(args.submit_due):
            job, _created = jobs.submit(request)
            print(canonical({"job_id": job["job_id"], "state": job["state"]}).decode())
        return
    if args.discover_mirtype:
        try:
            if "mirtype" not in creds.keys:
                raise Blocked("mirtype_credentials_missing")
            approvals = strict_json(private_path(args.approvals).read_bytes())
            request = discover_mirtype(approvals, datetime.now(timezone.utc))
            if request is None:
                print(canonical({"state": "nothing_due"}).decode())
                return
            job, created = jobs.submit(request)
            result = {"job_id": job["job_id"], "job_type": job["request"]["job_type"],
                      "state": job["state"], "created": created}
            readback = discover_mirtype_production(job, approval_for(approvals, request), creds.keys["mirtype"])
            if readback is not None:
                observed, new = jobs.submit(readback)
                result["production_readback"] = {"job_id": observed["job_id"], "state": observed["state"], "created": new}
        except (Blocked, ValueError, KeyError, OSError) as error:
            print(canonical({"state": "blocked", "reason": str(error) if isinstance(error, Blocked)
                             else "mirtype_owner_approval_invalid"}).decode())
            raise SystemExit(1) from None
        print(canonical(result).decode())
        return
    if args.discover_community_digest:
        approvals = json.loads(private_path(args.approvals).read_bytes())
        try:
            request = discover_community_digest(approvals, datetime.now(timezone.utc))
            if request is None:
                print(canonical({"state": "nothing_due"}).decode())
                return
            job, created = jobs.submit(request)
            application = discover_community_digest_application(approvals, job, creds.keys)
            if application is not None:
                job, created = jobs.submit(application)
        except (Blocked, ValueError, KeyError) as error:
            reason = str(error) if isinstance(error, Blocked) else "community_digest_owner_request_invalid"
            print(canonical({"state": "blocked", "reason": reason}).decode())
            raise SystemExit(1) from None
        print(canonical({"job_id": job["job_id"], "job_type": job["request"]["job_type"],
                         "state": job["state"], "created": created}).decode())
        return
    if args.discover_notebook:
        token = private_path(args.github_token_file).read_text().strip() if args.github_token_file else None
        approvals = json.loads(private_path(args.approvals).read_bytes())
        try:
            request = discover_notebook(approvals, lambda n: read_notebook_pull(n, token), datetime.now(timezone.utc))
        except (Blocked, ValueError, KeyError) as error:
            print(canonical({"state": "blocked", "reason": str(error) if isinstance(error, Blocked)
                             else "notebook_owner_approval_invalid"}).decode())
            raise SystemExit(1)
        if request is None:
            print(canonical({"state": "nothing_due"}).decode())
            return
        job, created = jobs.submit(request)
        print(canonical({"job_id": job["job_id"], "state": job["state"], "created": created}).decode())
        return
    worker = Worker(jobs, creds.keys, json.loads(private_path(args.approvals).read_bytes()))
    if args.retry is not None and (not matches(HEX, args.retry) or jobs.get(args.retry) is None):
        parser.error("unknown job")
    for identifier in ([args.retry] if args.retry is not None else jobs.pending()):
        result = worker.run(identifier, retry=args.retry is not None)
        if result is not None:
            print(canonical({k: result[k] for k in ("job_id", "state", "checkpoint", "reason")}).decode())


if __name__ == "__main__":
    main()
