"""Seal an isolated owner Community export as a reusable local Git commit."""

import argparse
from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from community_locale_cdn import PARENT_BASE
from export_community_cdn import main as export_cdn
from materialize_community_publication_runtime import RuntimeInputError, private_owner_bytes, write_owner_only
from owned_publication import (
    COMMUNITY_ADMISSION_JOB, HEX, Blocked, Jobs, canonical, digest, matches, private_path,
    signed_receipt, strict_json, verify_receipt,
)
from owned_publication_workers import exact_repo, git, source_file
from webr_community_publication_checkpoint import CheckpointError, read_checkpoint, verify_export
from webr_owned_community_candidate import candidate_directory, require_isolated_network, sync_directory


CDN_REPOSITORY = "statground/web-r_CDN2_community"
CDN_ORIGIN = f"https://github.com/{CDN_REPOSITORY}.git"
EXPORT_PROOF = "community/ko/generation-proof.json"
EXPORT_REF = "refs/webr-owner-exports/"
EXPORT_RECEIPT = "cdn-export-receipt.json"
ZERO_OBJECT = "0" * 40


def build_export(repo, parent_revision, generation, job, jobs, key_path, env_file):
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
            if export_cdn(args):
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


def prepare_export(state, key_path, job_id, repo, env_file):
    require_isolated_network()
    if not matches(HEX, job_id):
        raise Blocked("owner_cdn_export_job_id")
    private_path(state, directory=True)
    private_path(repo, directory=True)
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
            export = build_export(repo, parent[1], generation, job, jobs, key_path, env_file)
            rendered = export["checkpoint"]
            if rendered["parent_authority_sha256"] != evidence["parent_authority_sha256"]:
                raise Blocked("owner_cdn_export_parent_changed")
            payload = signed_receipt(key, job, "applied", {**export, "kind": "native_cdn_export",
                                                           "handoff_sha256": handoff_sha256})
            with TemporaryDirectory(prefix="cdn-receipt-", dir=job_root) as staging:
                receipt = Path(staging) / EXPORT_RECEIPT
                write_owner_only(receipt, canonical(payload))
                receipt.rename(path)
                sync_directory(job_root)
        sealed = verify_receipt(key, strict_json(private_owner_bytes(path, 64 << 10)))
        result = sealed["evidence"]
        if (sealed["job_id"] != job_id or sealed["stage"] != "applied" or result["kind"] != "native_cdn_export"
                or result["handoff_sha256"] != handoff_sha256):
            raise Blocked("owner_cdn_export_receipt_identity")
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
    parser.add_argument("--cdn-root", required=True, type=Path)
    parser.add_argument("--env-file", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        result = prepare_export(args.state.absolute(), args.receipt_key.absolute(), args.job_id,
                                args.cdn_root.absolute(), args.env_file.absolute())
    except (Blocked, CheckpointError, RuntimeInputError, OSError, ValueError, KeyError, TypeError, SystemExit):
        print(json.dumps({"stage": "cdn_export", "state": "blocked", "reason": "owner_cdn_export_refused"}), file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
