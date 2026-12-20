"""Record the recurring Community publisher's read-only admission on its owner."""

import argparse
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
from functools import partial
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
from webr_owned_community_candidate import (
    candidate_attempted, require_isolated_network, resume_candidate, store_candidate,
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


def captured_candidate(loader_module, publisher, client, endpoints, parent, generation=None):
    loader = loader_module.Loader(client, endpoints)
    generation = generation or publisher.format_time(loader.publisher.database_now())
    candidate = loader.candidate(generation)
    if candidate.generation != generation or candidate.previous_generation != parent["generation"]:
        raise Blocked("candidate_parent_changed")
    counts = loader_module.candidate_public_breakdown(candidate)["counts"]
    if not counts["cdn_visible"]:
        raise Blocked("candidate_visible_rows_missing")
    plan = {
        "generation": generation, "source_sha256": candidate.source_sha256,
        "previous_generation": candidate.previous_generation, "row_count": len(candidate.rows),
        "visible_row_count": counts["visible"], "cdn_item_count": counts["cdn_visible"],
        "userinfo_batch": candidate.dimension.refresh_batch,
    }
    return loader, candidate, plan


@contextmanager
def observe(source_sha, state, client_archive, *, isolated=False, generation=None, recovering=False):
    if isolated:
        require_isolated_network()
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

            endpoints = [publisher.Endpoint(name, inputs / "endpoints" / f"{name}.xml")
                         for name in publisher.ENDPOINT_NAMES]
            sql_client = publisher.Client(client, endpoints)
            require_qualified_reader_epochs(inputs, sql, source_sha=source_sha)
            config = inputs / "endpoints" / "s1r1.xml"
            if recovering:
                if not isolated:
                    raise Blocked("candidate_write_requires_isolated_admission")
                loader = loader_module.Loader(sql_client, endpoints)
                yield None, partial(store_candidate, admitted=None, candidate=None, loader=loader,
                                    loader_module=loader_module, publisher=publisher, client=client, config=config)
                return
            if isolated:
                parent = publisher.Publisher(sql_client, endpoints).latest_state().authority()
            else:
                parent = capture_locale_parent(inputs, sql)
            parent_hash = publisher.canonical_json_hash(parent)
            try:
                loader, candidate, plan = captured_candidate(
                    loader_module, publisher, sql_client, endpoints, parent, generation)
            except publisher.PublishError:
                raise Blocked("native_candidate_preflight_failed") from None
            if not isolated:
                require_live_locale_parent(parent_hash)
            evidence = {
                "scope": "native-isolated-test" if isolated else "native-read-only",
                "source_sha": source_sha, "sql_sha": runtime.SQL_SHA,
                "reader_bundle_sha256": selected["bundle_sha256"], "reader_count": len(inventory["readers"]),
                "reader_inventory_revision": inventory["reader_inventory_revision"],
                "parent_generation": parent["generation"], "parent_authority_sha256": parent_hash,
                "parent_cdn_base_url": parent["cdn_base_url"], "candidate_plan": plan,
            }
            yield evidence, partial(store_candidate, admitted=evidence, candidate=candidate, loader=loader,
                                    loader_module=loader_module, publisher=publisher, client=client, config=config)


def admit(jobs, key, source_sha, slot, current, read, *, prepare=None):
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
        if job["state"] == "applied":
            return resume_candidate(jobs, key, job), created
        if job["state"] == "test_verified":
            receipt = verify_receipt(key, job["receipt"])
            if (receipt["job_id"] != job["job_id"] or receipt["stage"] != job["state"]
                    or receipt["evidence"]["scope"] not in ("native-read-only", "native-isolated-test")):
                raise Blocked("native_admission_receipt_mismatch")
            if prepare is None:
                return job, created
            if receipt["evidence"]["scope"] != "native-isolated-test":
                raise Blocked("candidate_write_requires_isolated_admission")
            existing = resume_candidate(jobs, key, job)
            if existing is not None:
                return existing, created
            if candidate_attempted(jobs, job):
                return prepare(job), created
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
        if job["state"] == "validated":
            evidence = verify_receipt(key, job["receipt"])["evidence"]
            job = jobs.advance(job, "test_verified", signed_receipt(key, job, "test_verified", evidence))
        return (prepare(job) if prepare is not None else job), created


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--source-sha", required=True)
    cli.add_argument("--state", required=True, type=Path)
    cli.add_argument("--receipt-key", required=True, type=Path)
    cli.add_argument("--client-archive", required=True, type=Path)
    cli.add_argument("--run-key", help="exact KST slot for replay or status")
    cli.add_argument("--prepare-isolated", action="store_true", help="store a TEST candidate on loopback only")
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
        isolated = args.prepare_isolated
        if isolated:
            require_isolated_network()
        jobs = Jobs(args.state, native_admission=True)
        with ExitStack() as stack:
            stage = None

            def read(generation=None, *, recovering=False):
                nonlocal stage
                evidence, stage = stack.enter_context(observe(args.source_sha, args.state, args.client_archive,
                                                               isolated=isolated, generation=generation,
                                                               recovering=recovering))
                return evidence

            def prepare(job):
                if stage is None:
                    if candidate_attempted(jobs, job):
                        read(recovering=True)
                    else:
                        admitted = verify_receipt(key, job["receipt"])["evidence"]
                        read(admitted["candidate_plan"]["generation"])
                return stage(jobs, key, job)

            job, created = admit(jobs, key, args.source_sha, slot, now, read,
                                 prepare=prepare if isolated else None)
    except (Blocked, Conflict, OSError, ValueError, RuntimeError):
        print(json.dumps({"state": "blocked", "reason": "native_admission_request_refused"}), file=sys.stderr)
        return 2
    result = {**public_job(job), "created": created}
    if job["state"] in ("test_verified", "applied"):
        result["evidence"] = verify_receipt(key, job["receipt"])["evidence"]
    print(json.dumps(result, sort_keys=True))
    return 2 if job["state"] in ("blocked", "failed") else 0


if __name__ == "__main__":
    raise SystemExit(main())
