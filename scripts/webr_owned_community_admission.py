"""Record the recurring Community publisher's read-only admission on its owner."""

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

import materialize_community_publication_runtime as runtime
from owned_publication import (
    Blocked, COMMUNITY_ADMISSION_JOB, COMMUNITY_ADMISSION_MINUTES, Conflict, Jobs,
    REQUEST_SCHEMA, RequestError, canonical, digest, normalize, public_job, signed_receipt, verify_receipt,
)
from webr_community_publication_fallback import (
    FallbackError, ReaderQualificationError, capture_locale_parent,
    require_live_locale_parent, require_qualified_reader_epochs,
)


KST = ZoneInfo("Asia/Seoul")
SLOT_LENGTH = timedelta(minutes=30)


def active_slot(now):
    now = now.astimezone(KST)
    first = now.replace(minute=COMMUNITY_ADMISSION_MINUTES[0], second=0, microsecond=0)
    return first + ((now - first) // SLOT_LENGTH) * SLOT_LENGTH


def request_for(source_sha, slot):
    return {
        "schema": REQUEST_SCHEMA, "app": "webr", "job_type": COMMUNITY_ADMISSION_JOB,
        "target_environment": "testgo", "repository": "statground/Statground_Data_R-project",
        "run_key": slot.isoformat(), "commit_sha": source_sha,
        "content_ids": ["community-generation"],
        "idempotency_key": "community-admission:" + slot.strftime("%Y-%m-%dT%H:%M"),
    }


def candidate_plan(loader_module, publisher, client, endpoints, parent):
    loader = loader_module.Loader(client, endpoints)
    generation = publisher.format_time(loader.publisher.database_now())
    candidate = loader.candidate(generation)
    if candidate.generation != generation or candidate.previous_generation != parent["generation"]:
        raise Blocked("candidate_parent_changed")
    counts = loader_module.candidate_public_breakdown(candidate)["counts"]
    if not counts["cdn_visible"]:
        raise Blocked("candidate_visible_rows_missing")
    return {
        "generation": generation, "source_sha256": candidate.source_sha256,
        "previous_generation": candidate.previous_generation, "row_count": len(candidate.rows),
        "visible_row_count": counts["visible"], "cdn_item_count": counts["cdn_visible"],
        "userinfo_batch": candidate.dimension.refresh_batch,
    }


def observe(source_sha, state, client_archive):
    selected = runtime.prelease_source_selection(source_sha)
    configs, inventory, tokens, bundle = runtime.native_owner_input_bundles(source_sha, runtime.SQL_SHA)
    sql = Path(runtime.__file__).resolve().parents[1] / "statground-sql"
    runtime.native_runtime_parent(state)
    with TemporaryDirectory(prefix="admission-", dir=state) as scratch:
        private = Path(scratch)
        inputs = private / "inputs"
        runtime.materialize(inputs, private, configs, inventory, tokens,
                            prelease_runtime_proof=bundle, native_source_sha=source_sha)
        client = inputs / "clickhouse-client" / "bin" / "clickhouse-client"
        client.parent.mkdir(parents=True, mode=0o700)
        runtime.install_native_preflight_client(client_archive, client)
        with runtime.checked_sql_publisher(
                recheck=lambda: runtime.prelease_source_selection(source_sha) == selected,
                include_loader=True) as publisher:
            import webr_community_generation_loader as loader_module

            require_qualified_reader_epochs(inputs, sql, source_sha=source_sha)
            parent = capture_locale_parent(inputs, sql)
            parent_hash = publisher.canonical_json_hash(parent)
            endpoints = [publisher.Endpoint(name, inputs / "endpoints" / f"{name}.xml")
                         for name in publisher.ENDPOINT_NAMES]
            try:
                plan = candidate_plan(loader_module, publisher, publisher.Client(client, endpoints), endpoints, parent)
            except publisher.PublishError:
                raise Blocked("native_candidate_preflight_failed") from None
            require_live_locale_parent(parent_hash)
    return {
        "scope": "native-read-only", "source_sha": source_sha, "sql_sha": runtime.SQL_SHA,
        "reader_bundle_sha256": selected["bundle_sha256"], "reader_count": len(inventory["readers"]),
        "reader_inventory_revision": inventory["reader_inventory_revision"],
        "parent_generation": parent["generation"], "parent_authority_sha256": parent_hash,
        "parent_cdn_base_url": parent["cdn_base_url"],
        "candidate_plan": plan,
    }


def admit(jobs, key, source_sha, slot, current, read):
    request = request_for(source_sha, slot)
    if slot == current:
        job, created = jobs.submit(request)
    else:
        identity = normalize(request, native_admission=True)
        identity.pop("idempotency_key")
        job, created = jobs.get(digest(canonical(identity))), False
        if job is None or slot > current:
            raise RequestError("inactive_community_admission_slot")
    lock = jobs.lock(job["job_id"])
    if lock is None:
        return jobs.get(job["job_id"]), created
    with lock:
        job = jobs.get(job["job_id"])
        if job["state"] == "test_verified":
            receipt = verify_receipt(key, job["receipt"])
            if (receipt["job_id"] != job["job_id"] or receipt["stage"] != job["state"]
                    or receipt["evidence"]["scope"] != "native-read-only"):
                raise Blocked("native_admission_receipt_mismatch")
            return job, created
        if job["state"] in ("failed", "blocked"):
            return job, created
        if slot != current:
            return jobs.advance(job, "blocked", reason="missed_community_admission_slot"), created
        if job["state"] == "queued":
            job = jobs.advance(job, "running")
        if job["state"] == "running":
            try:
                evidence = read()
            except (Blocked, ReaderQualificationError) as error:
                return jobs.advance(job, "blocked", reason=str(error)), created
            except (FallbackError, OSError, ValueError, KeyError, runtime.RuntimeInputError):
                return jobs.advance(job, "blocked", reason="native_admission_read_unavailable"), created
            job = jobs.advance(job, "validated", signed_receipt(key, job, "validated", evidence))
        evidence = verify_receipt(key, job["receipt"])["evidence"]
        return jobs.advance(job, "test_verified", signed_receipt(key, job, "test_verified", evidence)), created


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--source-sha", required=True)
    cli.add_argument("--state", required=True, type=Path)
    cli.add_argument("--receipt-key", required=True, type=Path)
    cli.add_argument("--client-archive", required=True, type=Path)
    cli.add_argument("--run-key", help="exact KST slot for replay or status")
    args = cli.parse_args()
    os.umask(0o077)
    now = active_slot(datetime.now(timezone.utc))
    try:
        slot = datetime.fromisoformat(args.run_key) if args.run_key else now
        if slot.utcoffset() != now.utcoffset() or slot.second or slot.microsecond:
            raise RequestError("invalid_community_admission_slot")
        key = runtime.private_owner_bytes(args.receipt_key, 32)
        if len(key) != 32:
            raise RequestError("invalid_receipt_key")
        job, created = admit(Jobs(args.state, native_admission=True), key, args.source_sha, slot, now,
                             lambda: observe(args.source_sha, args.state, args.client_archive))
    except (Blocked, Conflict, OSError, ValueError, runtime.RuntimeInputError):
        print(json.dumps({"state": "blocked", "reason": "native_admission_request_refused"}), file=sys.stderr)
        return 2
    result = {**public_job(job), "created": created}
    if job["state"] == "test_verified":
        result["evidence"] = verify_receipt(key, job["receipt"])["evidence"]
    print(json.dumps(result, sort_keys=True))
    return 2 if job["state"] in ("blocked", "failed") else 0


if __name__ == "__main__":
    raise SystemExit(main())
