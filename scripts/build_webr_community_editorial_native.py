#!/usr/bin/env python3
"""Build a signed Community candidate and commit its CDN tree in a private local checkout."""

import argparse
from base64 import b64encode
import fcntl
import json
import os
import re
from pathlib import Path
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory

from clickhouse_pressure_gate import TARGET_ENV, evaluate, fetch_snapshot, load_thresholds
from community_editorial_handoff import SignedEditorialInput, editorial_path, read_handoff, read_settings
from dump_community_generation_rows import DumpError, dump_rows
from export_community_cdn import candidate_projection_json_bytes, go_canonical_json_bytes, load_env
from materialize_community_publication_runtime import (
    ENDPOINTS, GENERATION, MAX_BUNDLE_BYTES, SQL_SHA, RuntimeInputError, install_native_preflight_client, materialize,
    native_owner_input_bundles, native_runtime_parent, private_owner_bytes, write_owner_only,
)
from owned_publication import HEX, Blocked, canonical, digest, matches, private_path, strict_json
from owned_publication_workers import NO_ACTIONS, command, exact_repo, git, source_file
from publish_webr_community_editorial_native import (
    CDN_REPOSITORY, PROOF_PATH, check_cdn_checkout, qualified_source, write_stage_bytes,
)
from qualify_webr_community_locales import COMMIT, LOCALES
from verify_community_editorial_release import sync_directory
from verify_community_generation_cdn import BASE_RE, MAX_PROOF_BYTES
from webr_community_publication_fallback import FallbackError, require_live_locale_parent

SQL_DIR = "docker-compose/50005_Clickhouse_Statground"
SCOPED_LOADER_SHA = "f843a4ad4256734aef29e10f4e0677450008f4a3"
MIXED_KINDS = frozenset({"locales", "covers", "workshop-editions"})
LOADER_PATH = f"{SQL_DIR}/webr_community_generation_loader.py"
PUBLISHER_PATH = f"{SQL_DIR}/webr_community_generation_publisher.py"
PRESSURE_TARGETS = ",".join((
    "local:mart_webr.community_feed_snapshot_v1_local",
    "local:mart_webr.community_feed_generation_proof_v1_local",
    "replica:mart_webr.community_feed_publish_lease_v1_local",
    "replica:mart_webr.community_feed_generation_marker_v1_local",
    "replica:mart_webr.community_feed_serving_pointer_v1_local",
    "replica:mart_webr.community_publication_reader_transition_ack_v2_local",
))
LOAD_INTENT = "generation-intent.json"
LOAD_RECEIPT = "loader-receipt.json"
PROJECTION = "candidate-cdn-projection.json"
ROWS = "candidate-public-rows.jsonl"
EXPORT = "community-export.json"
COMMIT_INTENT = "cdn-commit-intent.json"
CDN_RECEIPT = "local-cdn-candidate.json"
SCHEMA = "webr.r-community.native-candidate.v1"
UPLOAD_RECEIPT = "cdn-upload.json"
CDN_MAIN = "refs/heads/main"
CDN_HTTPS = f"https://github.com/{CDN_REPOSITORY}.git"
SSH = "core.sshCommand=/usr/bin/ssh -o BatchMode=yes -o StrictHostKeyChecking=yes"


def sql_loader(source_root, *, preserve_parent=False):
    default = source_root / "statground-sql"
    repo = editorial_path(source_root / "statground-sql-workshop" if preserve_parent else default)
    revision = SCOPED_LOADER_SHA if preserve_parent else SQL_SHA
    exact_repo(repo, "statground/Statground_SQL", revision)
    if git(repo, "rev-parse", "HEAD").decode().strip() != revision:
        raise Blocked("community_native_loader_sql_revision")
    for relative in (LOADER_PATH, PUBLISHER_PATH):
        local = repo / relative
        if local.resolve() != local or local.read_bytes() != source_file(repo, revision, relative):
            raise Blocked("community_native_loader_sql_source_changed")
    if preserve_parent and source_file(repo, revision, PUBLISHER_PATH) != source_file(default, SQL_SHA, PUBLISHER_PATH):
        raise Blocked("community_native_loader_publisher_differs")
    return repo / LOADER_PATH


def load_candidate(runtime, request, loader, client, inputs, export_env, selected_articles):
    intent_path = runtime / LOAD_INTENT
    receipt_path = runtime / LOAD_RECEIPT
    projection_path = runtime / PROJECTION
    new_load = not intent_path.exists()
    if not new_load:
        intent, _ = read_settings(intent_path)
        if intent["request"] != request:
            raise Blocked("community_native_generation_intent_changed")
        try:
            receipt, _ = read_settings(receipt_path)
        except FileNotFoundError:
            raise Blocked("community_native_generation_outcome_unknown") from None
    else:
        if receipt_path.exists() or projection_path.exists():
            raise Blocked("community_native_generation_intent_missing")
        endpoint = inputs / "endpoints" / "s1r1.xml"

        def database_clock():
            raw = command([str(client), "--config-file", str(endpoint), "--query",
                           "SELECT toString(now64(6, 'UTC')) FORMAT TSVRaw"], timeout=12).decode().strip()
            if not matches(GENERATION, raw):
                raise Blocked("community_native_generation_clock")
            return raw

        def run_loader(phase, generation, timeout, *extra):
            args = [sys.executable, "-B", str(loader), phase, "--generation", generation,
                    "--clickhouse-client", str(client), *extra]
            if request.get("preserve_parent"):
                args.extend(("--preserve-parent", request["parent_authority"]))
            for name in ENDPOINTS:
                args.extend(("--endpoint", f"{name}={inputs / 'endpoints' / (name + '.xml')}"))
            return strict_json(command(args, timeout=timeout))

        try:
            snapshot = fetch_snapshot({**export_env, TARGET_ENV: PRESSURE_TARGETS})
        except (RuntimeError, ValueError):
            raise Blocked("community_native_load_pressure_unavailable") from None
        if evaluate(snapshot, load_thresholds({})):
            raise Blocked("community_native_load_pressure_gate")
        preflight_generation = database_clock()
        preflight = run_loader("preflight", preflight_generation, 120)
        if (preflight.get("status") != "preflight_pass" or preflight.get("generation") != preflight_generation
                or preflight.get("previous_generation") != request["parent_generation"]
                or (request.get("preserve_parent") and preflight.get("preserved_parent_authority") != request["parent_authority"])):
            raise Blocked("community_native_load_parent_changed")
        require_live_locale_parent(request["parent_authority"])
        generation = database_clock()
        if generation <= preflight_generation:
            raise Blocked("community_native_generation_clock")
        intent = {"request": request, "generation": generation}
        # After this durable intent, an incomplete four-replica load cannot be retried
        # as a new generation or treated as a complete projection.
        write_owner_only(intent_path, canonical(intent))
        sync_directory(runtime)
        receipt = run_loader("load", generation, 200, "--cdn-projection-output", str(projection_path))
    check_loader_receipt(receipt, intent, projection_path, selected_articles)
    if new_load:
        write_owner_only(receipt_path, canonical(receipt))
        sync_directory(runtime)
    rows = runtime / ROWS
    if not rows.exists():
        with TemporaryDirectory(dir=runtime, prefix="candidate-rows-") as temporary:
            partial = Path(temporary) / ROWS
            result = dump_rows(client, inputs / "endpoints" / "s1r1.xml", receipt["generation"], partial)
            if result["row_count"] != receipt["cdn_item_count"]:
                raise Blocked("community_native_candidate_rows_incomplete")
            partial.replace(rows)
            sync_directory(runtime)
    return receipt


def check_loader_receipt(receipt, intent, path, articles):
    generation = intent["generation"]
    request = intent["request"]
    if (not matches(GENERATION, generation) or receipt.get("status") != "candidate_loaded"
            or receipt.get("generation") != generation
            or receipt.get("previous_generation") != request["parent_generation"]
            or (request.get("preserve_parent") and receipt.get("preserved_parent_authority") != request["parent_authority"])
            or any(type(receipt.get(key)) is not int or receipt[key] <= 0 for key in ("visible_row_count", "cdn_item_count"))
            or any(not matches(HEX, receipt.get(key)) for key in (
                "cdn_projection_sha256", "cdn_identity_hash", "source_sha256"))):
        raise Blocked("community_native_generation_receipt_invalid")
    projection = strict_json(private_owner_bytes(path, 16 * 1024 * 1024))
    expected = projection.pop("projection_sha256", None)
    items = projection.get("items")
    if (projection.get("schema") != "web-r.community.candidate-cdn-projection.v1"
            or projection.get("generation") != generation or receipt["cdn_projection_sha256"] != expected
            or projection.get("item_count") != receipt["cdn_item_count"]
            or projection.get("identity_hash") != receipt.get("cdn_identity_hash")
            or projection.get("source_sha256") != receipt.get("source_sha256")
            or not isinstance(items, dict) or len(items) != receipt["cdn_item_count"]
            or digest(candidate_projection_json_bytes(projection)) != expected or not articles.issubset(items)):
        raise Blocked("community_native_generation_projection_changed")


def check_proof(body, report):
    proof = strict_json(body) if 0 < len(body) <= MAX_PROOF_BYTES else {}
    if (proof.get("complete") is not True or
            any(proof.get(key) != report[field] for key, field in (
                ("generation", "generation"), ("item_count", "generation_item_count"),
                ("identity_hash", "generation_identity_hash"), ("content_hash", "generation_content_hash")))):
        raise Blocked("community_native_cdn_proof_invalid")


def local_cdn_candidate(runtime, repo, request, receipt, handoff, export_path):
    generation = receipt["generation"]
    parent = request["cdn_parent_commit"]
    head = git(repo, "rev-parse", "HEAD").decode().strip()
    commit_intent_path = runtime / COMMIT_INTENT
    if commit_intent_path.exists():
        intent, _ = read_settings(commit_intent_path)
        report, report_sha = read_settings(runtime / EXPORT)
        if (intent.get("generation") != generation or intent.get("parent") != parent
                or intent.get("export_sha256") != report_sha or not matches(COMMIT, intent.get("tree"))):
            raise Blocked("community_native_cdn_commit_intent_changed")
    else:
        check_cdn_checkout(repo, parent)
        if git(repo, "status", "--porcelain=v1"):
            raise Blocked("community_native_cdn_checkout_changed")
        require_live_locale_parent(request["parent_authority"])
        editorial_mode = ["--editorial-only"] if request.get("preserve_parent") else []
        report = strict_json(command([
            sys.executable, "-B", str(Path(__file__).with_name("export_community_cdn.py")),
            "--env", str(export_path), "--cdn-root", str(repo), "--generation", generation,
            "--candidate-receipt", str(runtime / LOAD_RECEIPT), "--candidate-projection", str(runtime / PROJECTION),
            "--generation-rows-file", str(runtime / ROWS), "--locale-parent", str(runtime / "locale-parent.json"),
            "--editorial-handoff", str(handoff), *editorial_mode,
        ], timeout=540 if request.get("preserve_parent") else 235))
        if (report.get("generation") != generation or report.get("export_deferred") is not False
                or report.get("generation_complete") is not True or report.get("workshop_complete") is not True
                or report.get("generation_item_count") != receipt["cdn_item_count"]
                or report.get("generation_identity_hash") != receipt["cdn_identity_hash"]
                or report.get("locale_parent_generation") != request["parent_generation"]
                or report.get("locale_parent_authority") != request["parent_authority"]
                or ("locales" in request["identity"]["candidates"] and report.get("locale_count") != len(LOCALES))
                or ("covers" in request["identity"]["candidates"]
                    and (report.get("workshop_cover_selected_count") != request["cover_count"]
                         or report.get("workshop_cover_asset_count", 0) < request["cover_count"]))
                or (request.get("preserve_parent")
                    and (report.get("workshop_edition_selected_count", 0) != request["edition_count"]
                         or report.get("workshop_edition_removed_count") != 0))
                or any(report.get(key) != value for key, value in request["handoff"].items())):
            raise Blocked("community_native_export_incomplete")
        if git(repo, "rev-parse", "HEAD").decode().strip() != parent:
            raise Blocked("community_native_cdn_checkout_changed")
        git(repo, "add", "--", "community")
        git(repo, "diff", "--cached", "--check")
        paths = git(repo, "diff", "--name-only", "--cached", "-z").split(b"\0")[:-1]
        if not paths or any(not path.startswith(b"community/") for path in paths):
            raise Blocked("community_native_cdn_staging_scope")
        git(repo, "diff", "--exit-code")
        if git(repo, "ls-files", "--others", "--exclude-standard", "-z"):
            raise Blocked("community_native_cdn_staging_scope")
        check_proof(git(repo, "show", f":{PROOF_PATH}"), report)
        body = canonical(report)
        write_stage_bytes(runtime / EXPORT, body)
        intent = {"parent": parent, "generation": generation, "export_sha256": digest(body),
                  "tree": git(repo, "write-tree").decode().strip()}
        write_stage_bytes(commit_intent_path, canonical(intent))
        sync_directory(runtime)
    if head == parent:
        if git(repo, "write-tree").decode().strip() != intent["tree"]:
            raise Blocked("community_native_cdn_staged_tree_changed")
        git(repo, "diff", "--exit-code")
        if git(repo, "ls-files", "--others", "--exclude-standard", "-z"):
            raise Blocked("community_native_cdn_staging_scope")
        require_live_locale_parent(request["parent_authority"])
        git(repo, "-c", "user.name=statground-r-project-bot", "-c", "user.email=actions@users.noreply.github.com",
            "commit", "-m", "Build signed Web-R Community editorial candidate")
        head = git(repo, "rev-parse", "HEAD").decode().strip()
    exact_repo(repo, CDN_REPOSITORY, head)
    if (git(repo, "rev-list", "--parents", "-n", "1", head).decode().split() != [head, parent]
            or git(repo, "rev-parse", f"{head}^{{tree}}").decode().strip() != intent["tree"]
            or git(repo, "status", "--porcelain=v1")):
        raise Blocked("community_native_cdn_committed_tree_changed")
    proof = source_file(repo, head, PROOF_PATH)
    check_proof(proof, report)
    result = {"schema": SCHEMA, "status": "candidate_committed_locally", "generation": generation,
              "cdn_commit": head, "cdn_proof_sha256": digest(proof), "export_sha256": intent["export_sha256"],
              "intent_sha256": digest(canonical(request["identity"]))}
    write_stage_bytes(runtime / CDN_RECEIPT, canonical(result))
    return result


def cdn_remote_git(repo, *args):
    token = os.environ.get("STATGROUND_CDN2_ADMIN_TOKEN", "")
    if not token:
        return git(repo, "-c", SSH, *args)
    if (not re.fullmatch(r"[A-Za-z0-9_-]{20,4096}", token)
            or git(repo, "remote", "get-url", "origin").decode().strip() != CDN_HTTPS
            or git(repo, "remote", "get-url", "--all", "--push", "origin").decode().splitlines() != [CDN_HTTPS]):
        raise Blocked("community_native_cdn_credential_context")
    header = b64encode(("x-access-token:" + token).encode("ascii")).decode("ascii")
    try:
        result = subprocess.run([
            "/usr/bin/git", "-C", str(repo), "-c", "credential.helper=", "-c", "http.followRedirects=false",
            "-c", "core.hooksPath=/dev/null", f"--config-env=http.{CDN_HTTPS}.extraHeader=WEBR_CDN_AUTH_HEADER", *args,
        ], env={**NO_ACTIONS, "WEBR_CDN_AUTH_HEADER": "AUTHORIZATION: Basic " + header}, stdin=subprocess.DEVNULL,
            capture_output=True, timeout=60, check=True)
    except (OSError, subprocess.SubprocessError):
        raise Blocked("community_native_cdn_protected_remote_refused") from None
    return result.stdout


def cdn_main(repo):
    try:
        fields = cdn_remote_git(repo, "ls-remote", "--exit-code", "--refs", "origin", CDN_MAIN).decode().split()
    except Blocked:
        raise Blocked("community_native_cdn_remote_unavailable") from None
    if len(fields) != 2 or not matches(COMMIT, fields[0]) or fields[1] != CDN_MAIN:
        raise Blocked("community_native_cdn_remote_head_invalid")
    return fields[0]


def remote_cdn_contains(repo, head, candidate):
    if head == candidate:
        return True
    try:
        try:
            git(repo, "cat-file", "-e", f"{head}^{{commit}}")
        except Blocked:
            # Fetch the observed tip without moving the checkout or any local ref.
            cdn_remote_git(repo, "fetch", "--no-tags", "--no-write-fetch-head",
                           "--no-auto-maintenance", "--no-recurse-submodules", "origin", head)
        base = git(repo, "--no-replace-objects", "merge-base", head, candidate).decode().strip()
    except Blocked:
        raise Blocked("community_native_cdn_ancestry_unavailable") from None
    return base == candidate


def upload_candidate(runtime, repo, request, candidate):
    commit, parent = candidate["cdn_commit"], request["cdn_parent_commit"]
    check_cdn_checkout(repo, commit)
    observed = cdn_main(repo)
    upload_receipt = runtime / UPLOAD_RECEIPT
    if observed == parent:
        if upload_receipt.exists():
            raise Blocked("community_native_cdn_remote_parent_changed")
        origin = git(repo, "remote", "get-url", "origin").decode().strip()
        if git(repo, "remote", "get-url", "--all", "--push", "origin").decode().splitlines() != [origin]:
            raise Blocked("community_native_cdn_push_origin_changed")
        native_owner_input_bundles(request["source_sha"], SQL_SHA)
        require_live_locale_parent(request["parent_authority"])
        check_cdn_checkout(repo, commit)
        observed = cdn_main(repo)
        if observed == parent:
            try:
                cdn_remote_git(repo, "-c", "remote.origin.mirror=false", "push", "--porcelain", "--no-follow-tags",
                               "--recurse-submodules=no", "origin", f"{commit}:{CDN_MAIN}")
            except Blocked:
                # An interrupted push may already have reached the remote.
                pass
            observed = cdn_main(repo)
            if observed == parent:
                raise Blocked("community_native_cdn_upload_unconfirmed")
    if not remote_cdn_contains(repo, observed, commit):
        raise Blocked("community_native_cdn_remote_parent_changed")
    receipt = {**candidate, "status": "cdn_commit_confirmed", "ref": CDN_MAIN, "remote_sha": commit}
    if upload_receipt.exists():
        recorded, _ = read_settings(upload_receipt)
        recorded_head = recorded.pop("main_at_confirmation", commit)
        if recorded != receipt or not matches(COMMIT, recorded_head):
            raise Blocked("community_native_cdn_upload_receipt_changed")
        return {**recorded, "main_at_confirmation": recorded_head}
    receipt["main_at_confirmation"] = observed
    write_stage_bytes(upload_receipt, canonical(receipt))
    sync_directory(runtime)
    return receipt


def proved_load_for_export(runtime, request, articles, approved_load):
    if (not request.get("preserve_parent") or runtime.name != approved_load["runtime"]
            or (runtime / COMMIT_INTENT).exists() or (runtime / EXPORT).exists()
            or (runtime / UPLOAD_RECEIPT).exists() or (runtime.parent.parent / "editorial-readbacks").exists()):
        raise Blocked("community_native_recovered_load_scope")
    limits = {LOAD_INTENT: MAX_BUNDLE_BYTES, LOAD_RECEIPT: MAX_BUNDLE_BYTES, PROJECTION: 16 << 20,
              ROWS: 64 << 20, "locale-parent.json": MAX_BUNDLE_BYTES}
    if set(limits) != set(approved_load["digests"]):
        raise Blocked("community_native_recovered_load_evidence")
    for name, limit in limits.items():
        if digest(private_owner_bytes(runtime / name, limit)) != approved_load["digests"][name]:
            raise Blocked("community_native_recovered_load_evidence")
    intent, _ = read_settings(runtime / LOAD_INTENT)
    receipt, _ = read_settings(runtime / LOAD_RECEIPT)
    if (intent["request"] != {**request, "source_sha": approved_load["source"]}
            or intent["generation"] != approved_load["generation"]):
        raise Blocked("community_native_recovered_load_request")
    check_loader_receipt(receipt, intent, runtime / PROJECTION, articles)
    return receipt


def build_candidate(handoff, locale_parent, cdn_root, export_env_file, client_archive, source_sha, *,
                    checkout_parent=None, approved_load=None):
    qualified_source(source_sha)
    handoff = editorial_path(handoff)
    locale_parent = editorial_path(locale_parent)
    parent, _ = read_settings(locale_parent)
    parent_sha = digest(go_canonical_json_bytes(parent))
    cdn_parent = BASE_RE.fullmatch(parent.get("cdn_base_url", ""))
    if not cdn_parent or parent.get("complete") is not True or not matches(GENERATION, parent.get("generation")):
        raise Blocked("community_native_build_parent_invalid")
    inputs, provenance = read_handoff(handoff, parent_sha)
    if (not inputs or any(not isinstance(item, SignedEditorialInput) for item in inputs.values())
            or "editorial_transfer_receipt_sha256" not in provenance):
        raise Blocked("community_native_signed_handoff_required")
    articles = {uid for editorial in inputs.values() for uid in editorial.selection["community_uuids"]}
    identity = {"parent_authority": parent_sha, "candidates": provenance["editorial_packet_candidate_sha256"]}
    request = {"identity": identity, "source_sha": source_sha, "handoff": provenance,
               "parent_authority": parent_sha, "parent_generation": parent["generation"],
               "cdn_parent_commit": checkout_parent or cdn_parent.group(1),
               "cover_count": sum(len(item.selection["existing_workshop_cover_ids"]) for item in inputs.values())}
    if set(inputs) == {"locales"}:
        request.update(preserve_parent=True, edition_count=0)
    elif set(inputs) == MIXED_KINDS:
        request.update(preserve_parent=True, edition_count=len(inputs["workshop-editions"].candidate["workshop_editions"]))
    root = private_path(handoff.parent, directory=True) / "editorial-candidates"
    root.mkdir(mode=0o700, exist_ok=True)
    private_path(root, directory=True)
    runtime = root / digest(canonical(identity))
    runtime.mkdir(mode=0o700, exist_ok=True)
    native_runtime_parent(runtime)
    sync_directory(root)
    sync_directory(root.parent)
    cdn_root = private_path(editorial_path(cdn_root), directory=True)
    exact_repo(cdn_root, CDN_REPOSITORY, cdn_parent.group(1))
    exact_repo(cdn_root, CDN_REPOSITORY, request["cdn_parent_commit"])
    # Never move a caller's branch or stage in a shared working directory.
    if git(cdn_root, "rev-parse", "--show-toplevel").decode().strip() != str(cdn_root):
        raise Blocked("community_native_cdn_checkout_changed")
    if git(cdn_root, "rev-parse", "--abbrev-ref", "HEAD").decode().strip() != "HEAD":
        raise Blocked("community_native_cdn_detached_checkout_required")
    private_path(editorial_path(export_env_file))
    with os.fdopen(os.open(runtime / "build.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
                          | os.O_CLOEXEC, 0o600), "rb") as lock:
        owner = os.fstat(lock.fileno())
        if not stat.S_ISREG(owner.st_mode) or owner.st_uid != os.geteuid() or owner.st_mode & 0o077:
            raise Blocked("community_native_build_lock_custody")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"status": "running", "intent_sha256": runtime.name}
        write_stage_bytes(runtime / "locale-parent.json", canonical(parent))
        if approved_load is not None:
            receipt = proved_load_for_export(runtime, request, articles, approved_load)
            return local_cdn_candidate(runtime, cdn_root, request, receipt, handoff, export_env_file)
        if (runtime / LOAD_INTENT).exists():
            intent, _ = read_settings(runtime / LOAD_INTENT)
            if intent.get("request") != request:
                raise Blocked("community_native_generation_intent_changed")
            if not (runtime / LOAD_RECEIPT).exists():
                raise Blocked("community_native_generation_outcome_unknown")
            receipt, _ = read_settings(runtime / LOAD_RECEIPT)
            check_loader_receipt(receipt, intent, runtime / PROJECTION, articles)
            if (runtime / ROWS).is_file():
                return local_cdn_candidate(runtime, cdn_root, request, receipt, handoff, export_env_file)
        check_cdn_checkout(cdn_root, request["cdn_parent_commit"])
        if git(cdn_root, "status", "--porcelain=v1"):
            raise Blocked("community_native_cdn_checkout_changed")
        require_live_locale_parent(parent_sha)
        for editorial in inputs.values():
            editorial.verify_testgo()
        source_root = Path(__file__).resolve().parents[1]
        loader = sql_loader(source_root, preserve_parent=request.get("preserve_parent", False))
        configs, inventory, tokens, bundle = native_owner_input_bundles(source_sha, SQL_SHA)
        with TemporaryDirectory(dir=runtime, prefix="native-candidate-") as temporary:
            temporary = Path(temporary)
            inputs_dir = temporary / "inputs"
            materialize(inputs_dir, temporary, configs, inventory, tokens, prelease_runtime_proof=bundle,
                        native_source_sha=source_sha)
            client = inputs_dir / "clickhouse-client"
            install_native_preflight_client(client_archive, client)
            receipt = load_candidate(runtime, request, loader, client, inputs_dir, load_env(export_env_file), articles)
        return local_cdn_candidate(runtime, cdn_root, request, receipt, handoff, export_env_file)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", action="store_true", required=True)
    for option in ("handoff", "locale-parent", "cdn-root", "export-env", "client-archive"):
        parser.add_argument("--" + option, type=Path, required=True)
    parser.add_argument("--source-sha", required=True)
    args = parser.parse_args()
    try:
        report = build_candidate(args.handoff, args.locale_parent, args.cdn_root, args.export_env,
                                 args.client_archive, args.source_sha)
    except Blocked as exc:
        reason = str(exc)
        if not reason.isascii() or not reason.startswith("community_") or not reason.replace("_", "").isalnum():
            reason = "community_native_candidate_blocked"
        report = {"status": "blocked", "reason": reason}
    except (DumpError, FallbackError, RuntimeInputError, OSError, ValueError, KeyError, TypeError,
            subprocess.SubprocessError):
        report = {"status": "blocked", "reason": "community_native_candidate_inputs_unavailable"}
    print(json.dumps(report, sort_keys=True))
    return 1 if report["status"] == "blocked" else 0


if __name__ == "__main__":
    raise SystemExit(main())
