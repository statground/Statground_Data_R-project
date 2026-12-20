"""Seal an isolated owner Community export as a reusable local Git commit."""

import argparse
from contextlib import redirect_stdout
from functools import partial
from io import StringIO
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from community_locale_cdn import PARENT_BASE
from community_workshop_cdn import paired_live_covers
from export_community_cdn import (
    ClickHouseExportError, fetch_json_rows, fetch_notebook_display_rows, fetch_workshop_rows,
    generation_community_item, load_env, main as export_cdn, parse_generation_rows,
)
from materialize_community_publication_runtime import RuntimeInputError, private_owner_bytes, write_owner_only
from owned_publication import (
    COMMUNITY_ADMISSION_JOB, HEX, Blocked, Jobs, canonical, digest, matches, private_path,
    signed_receipt, strict_json, verify_receipt,
)
from owned_publication_workers import exact_repo, git
from webr_community_publication_checkpoint import CheckpointError, read_checkpoint, verify_export
from webr_owned_community_candidate import (
    candidate_directory, require_isolated_network, sync_directory, verify_candidate_handoff,
)


CDN_REPOSITORY = "statground/web-r_CDN2_community"
CDN_ORIGIN = f"https://github.com/{CDN_REPOSITORY}.git"
EXPORT_PROOF = "community/ko/generation-proof.json"
EXPORT_REF = "refs/webr-owner-exports/"
EXPORT_RECEIPT = "cdn-export-receipt.json"
CAPTURE_RECEIPT = "cdn-export-inputs.json"
CAPTURE_LIMIT = 64 << 20
QUERY_LIMIT = 16 << 20
ZERO_OBJECT = "0" * 40


def build_export(repo, parent_revision, generation, job, jobs, key_path, env_file, captured):
    parent_body = private_owner_bytes(candidate_directory(jobs, job) / "locale-parent.json", 64 << 10)
    with TemporaryDirectory(prefix="cdn-build-", dir=jobs.root) as directory:
        checkout = Path(directory) / "cdn"
        git(repo, "clone", "--shared", "--no-checkout", "--", str(repo), str(checkout))
        checkout.chmod(0o700)
        git(checkout, "remote", "set-url", "origin", CDN_ORIGIN)
        git(checkout, "checkout", "--detach", parent_revision)
        report = StringIO()
        args = ["--env", str(private_path(env_file)), "--cdn-root", str(checkout),
                "--owner-candidate", str(jobs.root), str(key_path), job["job_id"]]
        with redirect_stdout(report):
            if export_cdn(args, captured_inputs=captured):
                raise Blocked("owner_cdn_export_failed")
        proof = read_checkpoint(checkout / EXPORT_PROOF)
        checked = verify_export(generation, strict_json(parent_body), strict_json(report.getvalue()), proof)
        git(checkout, "add", "--all", "--", "community")
        git(checkout, "-c", "user.name=Statground owner publisher", "-c", "user.email=owner-publisher@users.noreply.github.com",
            "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null",
            "commit", "-m", "Export exact Web-R Community generation")
        commit = git(checkout, "rev-parse", "HEAD").decode().strip()
        git(repo, "fetch", "--no-tags", "--no-write-fetch-head", str(checkout), commit)
    return {"cdn_commit": commit, "checkpoint": checked}


def export_job(state, key_path, job_id):
    if not matches(HEX, job_id):
        raise Blocked("owner_cdn_export_job_id")
    private_path(state, directory=True)
    private_path(state / "jobs.sqlite3")
    key = private_owner_bytes(key_path, 32)
    if len(key) != 32:
        raise Blocked("owner_cdn_export_receipt_key")
    jobs = Jobs(state, native_admission=True)
    job = jobs.get(job_id)
    if not job or job["state"] != "applied" or job["request"]["job_type"] != COMMUNITY_ADMISSION_JOB:
        raise Blocked("owner_cdn_export_not_applied")
    applied = verify_receipt(key, job["receipt"])
    evidence = applied["evidence"]
    if applied["stage"] != "applied" or applied["job_id"] != job_id or evidence["scope"] != "native-isolated-test":
        raise Blocked("owner_cdn_export_handoff_identity")
    return jobs, job, key, evidence


def write_receipt(path, key, job, evidence, limit):
    payload = canonical(signed_receipt(key, job, "applied", evidence))
    if len(payload) > limit:
        raise Blocked("owner_cdn_receipt_size")
    with TemporaryDirectory(prefix="cdn-receipt-", dir=path.parent) as staging:
        receipt = Path(staging) / path.name
        write_owner_only(receipt, payload)
        receipt.rename(path)
        sync_directory(path.parent)


def read_receipt(path, key, job, kind, limit):
    receipt = verify_receipt(key, strict_json(private_owner_bytes(path, limit)))
    result = receipt["evidence"]
    if (receipt["job_id"] != job["job_id"] or receipt["stage"] != "applied" or result["kind"] != kind
            or result["handoff_sha256"] != digest(canonical(job["receipt"]))):
        raise Blocked("owner_cdn_export_receipt_identity")
    return result


def capture_inputs(state, key_path, job_id, env_file):
    """Capture the existing read-only projections only once for a sealed candidate."""
    jobs, job, key, evidence = export_job(state, key_path, job_id)
    job_root = private_path(jobs.root / job_id, directory=True)
    path = job_root / CAPTURE_RECEIPT
    lock = jobs.lock(job_id)
    if lock is None:
        raise Blocked("owner_cdn_export_busy")
    with lock:
        created = not os.path.lexists(path)
        if created:
            root = private_path(candidate_directory(jobs, job), directory=True)
            _, inputs = verify_candidate_handoff(key, job, root)
            rows = parse_generation_rows(inputs["candidate-public-rows.jsonl"])
            env = load_env(private_path(env_file))
            covers = paired_live_covers(evidence["parent_authority_sha256"])
            fetch = partial(fetch_json_rows, read_only=True, response_limit=QUERY_LIMIT)
            captured = fetch_workshop_rows(env, 0, fetch=fetch)
            captured["notebook_display"] = fetch_notebook_display_rows(
                env, (generation_community_item(row, "ko") for row in rows), fetch=fetch,
            )
            captured["retained_covers"] = covers
            write_receipt(path, key, job, {"kind": "native_cdn_export_inputs",
                                           "handoff_sha256": digest(canonical(job["receipt"])),
                                           "captured_inputs": captured}, CAPTURE_LIMIT)
        result = read_receipt(path, key, job, "native_cdn_export_inputs", CAPTURE_LIMIT)
        captured = result["captured_inputs"]
        return {"job_id": job_id, "created": created, "input_sha256": digest(canonical(captured)),
                "counts": {name: len(rows) for name, rows in captured.items()}}


def prepare_export(state, key_path, job_id, repo, env_file):
    require_isolated_network()
    private_path(repo, directory=True)
    jobs, job, key, evidence = export_job(state, key_path, job_id)
    parent = PARENT_BASE.fullmatch(evidence["parent_cdn_base_url"])
    if parent is None or git(repo, "rev-parse", "--show-toplevel").decode().strip() != str(repo):
        raise Blocked("owner_cdn_export_checkout")
    exact_repo(repo, CDN_REPOSITORY, parent[1])
    generation = evidence["candidate_handoff"]["generation"]
    handoff_sha256 = digest(canonical(job["receipt"]))
    job_root = private_path(jobs.root / job_id, directory=True)
    path = job_root / EXPORT_RECEIPT
    ref = EXPORT_REF + job_id
    lock = jobs.lock(job_id)
    if lock is None:
        raise Blocked("owner_cdn_export_busy")
    with lock:
        pinned = git(repo, "for-each-ref", "--format=%(objectname)", ref).decode().strip()
        created = not os.path.lexists(path)
        if created:
            if pinned:
                raise Blocked("owner_cdn_export_receipt_missing")
            captured = read_receipt(job_root / CAPTURE_RECEIPT, key, job, "native_cdn_export_inputs", CAPTURE_LIMIT)["captured_inputs"]
            export = build_export(repo, parent[1], generation, job, jobs, key_path, env_file, captured)
            rendered = export["checkpoint"]
            if rendered["parent_authority_sha256"] != evidence["parent_authority_sha256"]:
                raise Blocked("owner_cdn_export_parent_changed")
            rendered["input_sha256"] = digest(canonical(captured))
            write_receipt(path, key, job, {**export, "kind": "native_cdn_export",
                                           "handoff_sha256": handoff_sha256}, 64 << 10)
        result = read_receipt(path, key, job, "native_cdn_export", 64 << 10)
        commit = result["cdn_commit"]
        if (len(commit) != 40 or any(ch not in "0123456789abcdef" for ch in commit) or pinned and pinned != commit
                or git(repo, "show", "-s", "--format=%P", commit).decode().strip() != parent[1]):
            raise Blocked("owner_cdn_export_commit_binding")
        if not pinned:
            git(repo, "update-ref", ref, commit, ZERO_OBJECT)
        return {"job_id": job_id, "created": created, "cdn_commit": commit, **result["checkpoint"]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--receipt-key", required=True, type=Path)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--cdn-root", type=Path)
    parser.add_argument("--env-file", required=True, type=Path)
    parser.add_argument("--capture-inputs", action="store_true", help="capture read-only data before isolated export")
    args = parser.parse_args(argv)
    if args.capture_inputs == (args.cdn_root is not None):
        parser.error("select --capture-inputs or --cdn-root")
    stage = "capture_inputs" if args.capture_inputs else "cdn_export"
    try:
        common = (args.state.absolute(), args.receipt_key.absolute(), args.job_id)
        if args.capture_inputs:
            result = capture_inputs(*common, args.env_file.absolute())
        else:
            result = prepare_export(*common, args.cdn_root.absolute(), args.env_file.absolute())
    except (Blocked, CheckpointError, ClickHouseExportError, RuntimeInputError, OSError,
            ValueError, KeyError, TypeError, SystemExit):
        print(json.dumps({"stage": stage, "state": "blocked", "reason": "owner_cdn_export_refused"}), file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
