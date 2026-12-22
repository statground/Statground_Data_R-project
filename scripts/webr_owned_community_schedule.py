"""Run the scheduled Community publisher's read-only qualification on Server-web."""

import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zoneinfo import ZoneInfo

from owned_publication import (Blocked, COMMUNITY_NATIVE_RELEASE_JOB, COMMUNITY_NATIVE_STAGE_JOB, Jobs, OWNER_SCHEDULE_KEYS,
                               REQUEST_SCHEMA, canonical, digest, private_path, signed_receipt, strict_json, verify_receipt)


INSTALL = Path("/usr/local/libexec/webr-owned-notebook-projection")
COMMUNITY_SETTINGS = Path("/etc/webr-owned-community.json")
REPOSITORY = "statground/Statground_Data_R-project"
JOB = "community.generation.verify"
SOURCE_PLAN_JOB = "community.generation.prepare"
PUBLISHER_PREFLIGHT_JOB = "community.generation.publisher-preflight"
KST = ZoneInfo("Asia/Seoul")
CDN = re.compile(r"https://cdn[.]jsdelivr[.]net/gh/statground/web-r_CDN2_community@([a-f0-9]{40})")
TEST_ORIGIN = "https://testgo.web-r.org"
TEST_LIST = TEST_ORIGIN + "/blank/ajax_board/get_article_list/?lang=ko"
PROOF_FIELDS = {"item_count": "cdn_item_count", "identity_hash": "cdn_identity_hash",
                "content_hash": "cdn_content_hash", "generation": "generation",
                "withdrawal_revision": "withdrawal_revision", "account_authority_revision": "account_authority_revision",
                "category_authority_revision": "category_authority_revision"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def request_at(now, commit, kind=JOB):
    local = now.astimezone(KST)
    base = local.replace(minute=7, second=0, microsecond=0)
    slot = base + timedelta(minutes=30 * ((local.minute - 7) // 30))
    environment = "production" if kind in {COMMUNITY_NATIVE_STAGE_JOB, COMMUNITY_NATIVE_RELEASE_JOB} else "testgo"
    return {"schema": REQUEST_SCHEMA, "app": "webr", "job_type": kind, "target_environment": environment,
            "repository": REPOSITORY, "run_key": slot.isoformat(), "commit_sha": commit,
            "content_ids": ["r-community-generation"],
            "idempotency_key": OWNER_SCHEDULE_KEYS[kind] + ":" + slot.strftime("%Y%m%dT%H%M")}


def run_slot(jobs, key, request, inspect):
    job, _ = jobs.submit(request)
    lock = jobs.lock(job["job_id"])
    if lock is None:
        return {"state": "running", "job_id": job["job_id"]}
    with lock:
        job = jobs.get(job["job_id"])
        if job["state"] in ("queued", "running"):
            if job["state"] == "queued":
                job = jobs.advance(job, "running")
            try:
                evidence = inspect()
            except Blocked as error:
                job = jobs.advance(job, "blocked", reason=str(error))
            else:
                receipt = signed_receipt(key, job, "validated", evidence)
                job = jobs.advance(job, "validated", receipt)
        if job["state"] in ("validated", "test_verified"):
            proof = verify_receipt(key, job["receipt"])
            if proof["request"] != job["request"] or proof["stage"] != job["state"]:
                raise Blocked("community_schedule_checkpoint_mismatch")
            if job["state"] == "validated":
                receipt = signed_receipt(key, job, "test_verified", proof["evidence"])
                job = jobs.advance(job, "test_verified", receipt)
        return job


def published_proof(opener, parent):
    base = parent["cdn_base_url"]
    match = CDN.fullmatch(base)
    if not match:
        raise Blocked("community_schedule_cdn_address")
    url = base + "/community/ko/generation-proof.json"
    with opener.open(Request(url, headers={"Accept": "application/json"}), timeout=10) as response:
        if (response.geturl() != url or response.status != 200
                or response.headers.get("x-jsd-version", "").lower() != match[1]
                or response.headers.get("x-jsd-version-type", "").lower() != "commit"):
            raise Blocked("community_schedule_cdn_pin")
        raw = response.read(65537)
    if len(raw) > 65536:
        raise Blocked("community_schedule_cdn_proof_size")
    proof = strict_json(raw)
    if (not isinstance(proof, dict) or proof.get("schema") != "web-r.community.generation-proof.v2"
            or proof.get("complete") is not True
            or any(type(proof.get(field)) is not type(parent[key]) or proof[field] != parent[key]
                   for field, key in PROOF_FIELDS.items())):
        raise Blocked("community_schedule_cdn_proof_changed")
    return match[1], raw


def read_testgo(opener):
    request = Request(TEST_LIST, data=urlencode({"tag": "rcommunity", "page": 1}).encode(),
                      headers={"Cache-Control": "no-cache", "Origin": TEST_ORIGIN, "X-Statground-Synthetic-Probe": "true"})
    with opener.open(request, timeout=10) as response:
        authority = response.headers.get("X-WebR-Publication-Authority-Community", "")
        if (response.geturl() != TEST_LIST or response.status != 200
                or response.headers.get("X-WebR-Publication-Phase-Community") != "steady"
                or not re.fullmatch(r"[a-f0-9]{64}", authority)):
            raise Blocked("community_schedule_testgo_reader")
        listing = response.read((512 << 10) + 1)
    if len(listing) > 512 << 10:
        raise Blocked("community_schedule_testgo_listing")
    data = strict_json(listing)
    if (not isinstance(data, dict) or not isinstance(data.get("list"), dict) or not data["list"]
            or data.get("ok") is False or any(data.get(k) for k in ("pending", "partial", "partial_sections"))
            or not any(isinstance(row, dict) and re.fullmatch(r"/community/read/[a-f0-9-]{36}/", row.get("url", ""))
                       for row in data["list"].values())):
        raise Blocked("community_schedule_testgo_listing")
    return authority


def candidate_source_plan(native, previous_generation):
    generation = native.now()
    reply = native.execute(native.sql / "webr_community_generation_loader.py",
                           ["preflight", "--generation", generation,
                            "--clickhouse-client", native.client, *native.endpoints],
                           "community_schedule_source_plan", 100)
    evidence = strict_json(reply)
    if (evidence.get("status") != "preflight_pass" or evidence.get("generation") != generation
            or evidence.get("previous_generation") != previous_generation
            or type(evidence.get("row_count")) is not int or evidence["row_count"] <= 0
            or not re.fullmatch(r"[0-9a-f]{64}", evidence.get("source_sha256", ""))):
        raise Blocked("community_schedule_source_plan_changed")
    return {"planned_generation": generation, "source_rows": evidence["row_count"],
            "source_sha256": evidence["source_sha256"], "candidate_loaded": False}


def publisher_preflight(native, generation, base_url, proof_file, expected_parent):
    reply = native.execute(
        native.sql / "webr_community_generation_publisher.py",
        ["preflight", "--generation", generation, "--cdn-proof", str(proof_file), "--cdn-base-url", base_url,
         "--reader-inventory", str(native.runtime / "reader-inventory.json"),
         "--clickhouse-client", native.client, *native.endpoints],
        "community_schedule_publisher_preflight", 120,
    )
    result = strict_json(reply)
    if (not isinstance(result, dict) or result.get("status") != "preflight_pass" or result.get("generation") != generation
            or result.get("current_generation") != expected_parent
            or result.get("reader_count") != 2
            or any(type(result.get(field)) is not int or result[field] <= 0
                   for field in ("current_fence_token", "row_count", "visible_row_count"))
            or result["visible_row_count"] > result["row_count"]
            or not re.fullmatch(r"[a-f0-9]{64}", result.get("reader_inventory_sha256", ""))
            or result.get("orphan_bootstrap_ready") is not False):
        raise Blocked("community_schedule_publisher_preflight_changed")
    return {field: result[field] for field in ("generation", "current_generation", "reader_count", "current_fence_token",
                                               "row_count", "visible_row_count", "reader_inventory_sha256")}


def native_readback(worker, config, kind=JOB):
    with TemporaryDirectory(prefix=".community-schedule-proof-", dir=worker.ROOT / "jobs") as directory:
        work = Path(directory)
        os.chown(work, *worker.RUNNER)
        native = worker.Native(config, work)
        native.materialize()
        client = native.runtime / "clickhouse-client/bin/clickhouse-client"
        for path in (client.parent.parent, client.parent):
            path.mkdir(mode=0o700)
            os.chown(path, *worker.RUNNER)
        client.symlink_to(native.client)
        probe = work / "qualified-parent.py"
        worker.save(probe, b'''from pathlib import Path
import json
import sys
sys.path.insert(0, sys.argv[1])
from webr_community_publication_fallback import require_qualified_reader_epochs, capture_locale_parent
runtime, sql = map(Path, sys.argv[2:])
require_qualified_reader_epochs(runtime, sql)
print(json.dumps(capture_locale_parent(runtime, sql)))
''', owner=worker.RUNNER)
        args = [str(native.source / "scripts"), str(native.runtime), str(native.repo_sql)]
        parent = json.loads(native.execute(probe, args, "community_schedule_reader_and_parent", 55))
        native.pressure()
        opener = build_opener(NoRedirect())
        cdn_commit, proof = published_proof(opener, parent)
        proof_sha = digest(proof)
        test_authority = read_testgo(opener)
        if test_authority != digest(canonical(parent)):
            raise Blocked("community_schedule_testgo_parent_changed")
        checks = {}
        if kind == SOURCE_PLAN_JOB:
            checks["source_plan"] = candidate_source_plan(native, parent["generation"])
        if kind == PUBLISHER_PREFLIGHT_JOB:
            proof_file = work / "generation-proof.json"
            worker.save(proof_file, proof, owner=worker.RUNNER)
            check = publisher_preflight(native, parent["generation"], parent["cdn_base_url"], proof_file,
                                        parent["generation"])
            if check["visible_row_count"] != parent["visible_row_count"]:
                raise Blocked("community_schedule_publisher_visibility_changed")
            checks["publisher_preflight"] = check
        if json.loads(native.execute(probe, args, "community_schedule_parent_recheck", 55)) != parent:
            raise Blocked("community_schedule_parent_changed")
        # An existing runtime is revalidated against the original owner input.
        native.materialize()
        evidence = {"scope": "read_only", "data_sha": native.head, "sql_sha": native.sql_head,
                    "parent_generation": parent["generation"], "cdn_commit": cdn_commit,
                    "cdn_proof_sha256": proof_sha, "testgo_authority_sha256": test_authority,
                    "native_replica_count": len(worker.ENDPOINTS), "publication_executed": False}
        return {**evidence, **checks}


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--receipt-key-file", type=Path, required=True)
    parser.add_argument("--source-settings", type=Path, default=COMMUNITY_SETTINGS,
                        help="owner-private settings for the current Community publication source")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--source-plan", dest="kind", action="store_const", const=SOURCE_PLAN_JOB)
    modes.add_argument("--publisher-preflight", dest="kind", action="store_const", const=PUBLISHER_PREFLIGHT_JOB)
    parser.set_defaults(kind=JOB)
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise SystemExit("Protected Server-web runner required")
    for path in (INSTALL, INSTALL / "webr_owned_projection_server.py", INSTALL / "webr_owned_projection_protocol.py"):
        metadata = path.lstat()
        if metadata.st_uid != 0 or metadata.st_mode & 0o022 or path.resolve() != path:
            raise SystemExit("Protected worker integrity check failed")
    sys.path.insert(0, str(INSTALL))
    import webr_owned_projection_server as worker

    if worker.socket.gethostname().split('.')[0].lower() != "server-web":
        raise SystemExit("Protected Server-web runner required")
    with os.fdopen(os.open(worker.ROOT / "worker.lock", os.O_RDONLY | os.O_NOFOLLOW), "rb") as lock:
        metadata = os.fstat(lock.fileno())
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != 0:
            raise SystemExit("Protected worker lock integrity check failed")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(json.dumps({"state": "deferred", "reason": "owner_publisher_busy"}))
            return 3
        config = strict_json(private_path(args.source_settings).read_bytes())
        key = bytes.fromhex(private_path(args.receipt_key_file).read_text().strip())
        if len(key) != 32:
            raise SystemExit("Invalid private receipt credential")

        def inspect():
            try:
                return native_readback(worker, config, args.kind)
            except worker.Hold as error:
                raise Blocked(str(error)) from None
            except (OSError, subprocess.SubprocessError, TypeError, ValueError, KeyError):
                raise Blocked("community_schedule_readback_unavailable") from None

        job = run_slot(Jobs(args.state), key, request_at(datetime.now(timezone.utc), config["data_commit"], args.kind), inspect)
        print(json.dumps(job, sort_keys=True))
        return 0 if job["state"] == "test_verified" else 2


if __name__ == "__main__":
    raise SystemExit(main())
