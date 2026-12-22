"""Stage one Community snapshot in TEST through the existing SQL loader."""

import re

from export_community_cdn import go_canonical_json_bytes
from owned_publication import (Blocked, COMMUNITY_NATIVE_STAGE_JOB, COMMUNITY_STAGE_JOB, canonical, digest,
                               signed_receipt, strict_json, verify_receipt)
from webr_owned_community_schedule import PUBLISHER_PREFLIGHT_JOB, request_at
from webr_owned_projection_protocol import MAX_HANDOFF, MAX_PUBLIC_BYTES, read_bounded, save


def candidate_artifacts(candidate, parent_sha256, test_scope):
    snapshot_sha256 = digest(canonical(candidate.rows))
    manifest = {
        "generation": candidate.generation,
        "previous_generation": candidate.previous_generation,
        "source_sha256": candidate.source_sha256,
        "parent_sha256": parent_sha256,
        "test_scope": test_scope,
        "snapshot_sha256": snapshot_sha256,
        "row_count": len(candidate.rows),
        "withdrawal_revision": candidate.withdrawal_revision,
        "account_authority_revision": candidate.account_authority_revision,
        "category_authority_revision": candidate.category_authority_revision,
    }
    return {"artifact_sha256": snapshot_sha256, "manifest_sha256": digest(canonical(manifest)),
            "expected_parent_generation": parent_sha256}


def proof_evidence(proof, candidate, test_scope):
    if (proof.generation_id != candidate.generation or proof.row_count != len(candidate.rows)
            or proof.cdn_item_count <= 0 or not 0 < proof.cdn_item_count <= proof.visible_row_count <= proof.row_count
            or any(getattr(proof, field) != getattr(candidate, field) for field in
                   ("withdrawal_revision", "account_authority_revision", "category_authority_revision"))):
        raise Blocked("community_candidate_stage_proof_differs")
    return {"generation": proof.generation_id, "rows": proof.row_count, "visible_rows": proof.visible_row_count,
            "cdn_rows": proof.cdn_item_count, "cdn_identity_hash": proof.cdn_identity_hash,
            "native_proof_sha256": digest(canonical(proof.shared())), "test_scope": test_scope,
            "publication_executed": False}


def require_test_endpoints(loader, test_scope):
    if (not isinstance(test_scope, str) or not re.fullmatch(r"[a-f0-9]{32}", test_scope)
            or len(loader.endpoints) != 4 or {endpoint.name for endpoint in loader.endpoints} != {
        "s1r1", "s1r2", "s2r1", "s2r2",
    }):
        raise Blocked("community_candidate_stage_test_scope")
    for endpoint in loader.endpoints:
        rows = loader.client.query(endpoint.name, "SELECT getMacro('webr_candidate_test_scope') AS test_scope")
        if rows != [{"test_scope": test_scope}]:
            raise Blocked("community_candidate_stage_test_scope")


def stage_candidate(jobs, key, request, parent_sha256, test_scope, candidate, loader):
    if request.get("job_type") != COMMUNITY_STAGE_JOB or request.get("target_environment") != "testgo":
        raise Blocked("community_candidate_stage_test_only")
    for field, expected in candidate_artifacts(candidate, parent_sha256, test_scope).items():
        if request.get(field) != expected:
            raise Blocked("community_candidate_stage_artifact_differs")
    job, _ = jobs.submit(request)
    lock = jobs.lock(job["job_id"])
    if lock is None:
        return {"state": "running", "job_id": job["job_id"]}
    with lock:
        job = jobs.get(job["job_id"])
        if job["state"] == "running":
            # A stopped loader may have inserted some or all of the snapshot.
            return jobs.advance(job, "blocked", reason="community_candidate_load_outcome_requires_reconciliation")
        if job["state"] == "queued":
            require_test_endpoints(loader, test_scope)
            job = jobs.advance(job, "running")
            evidence = proof_evidence(loader.load(candidate), candidate, test_scope)
            job = jobs.advance(job, "validated", signed_receipt(key, job, "validated", evidence))
        if job["state"] in {"validated", "test_verified"}:
            receipt = verify_receipt(key, job["receipt"])
            if receipt["request"] != job["request"] or receipt["stage"] != job["state"]:
                raise Blocked("community_candidate_stage_checkpoint_differs")
            require_test_endpoints(loader, test_scope)
            observed = proof_evidence(loader.publisher.evidence(candidate.generation), candidate, test_scope)
            if observed != receipt["evidence"]:
                raise Blocked("community_candidate_stage_readback_differs")
            if job["state"] == "validated":
                job = jobs.advance(job, "test_verified", signed_receipt(key, job, "test_verified", observed))
        return job


def stage_scheduled_candidate(jobs, key, now, preflight_job_id, native):
    """Materialize a private regular candidate using the current protected worker."""
    request = request_at(now, native.head, COMMUNITY_NATIVE_STAGE_JOB)
    preflight = jobs.get(preflight_job_id)
    if (preflight is None or preflight["state"] != "test_verified"
            or preflight["request"]["job_type"] != PUBLISHER_PREFLIGHT_JOB):
        raise Blocked("community_native_stage_preflight_missing")
    witness = verify_receipt(key, preflight["receipt"])
    evidence = witness["evidence"]
    if (witness["stage"] != "test_verified" or witness["request"] != preflight["request"]
            or witness["request"]["run_key"] != request["run_key"]
            or witness["request"]["commit_sha"] != native.head
            or evidence["data_sha"] != native.head or evidence["sql_sha"] != native.sql_head
            or evidence["scope"] != "read_only" or evidence["publication_executed"] is not False
            or evidence["publisher_preflight"]["reader_count"] != 2
            or evidence["publisher_preflight"]["current_generation"] != evidence["parent_generation"]):
        raise Blocked("community_native_stage_preflight_differs")
    parent_sha = evidence["testgo_authority_sha256"]
    request.update(artifact_sha256=digest(canonical(preflight["receipt"])),
                   manifest_sha256=digest(canonical(evidence)), expected_parent_generation=parent_sha)
    submitted, _ = jobs.submit(request)
    lock = jobs.lock(submitted["job_id"])
    if lock is None:
        return {"state": "running", "job_id": submitted["job_id"]}
    with lock:
        job = jobs.get(submitted["job_id"])
        if job["state"] == "running":
            return jobs.advance(job, "blocked", reason="community_native_stage_outcome_requires_reconciliation")
        if job["state"] == "blocked":
            return job
        loader_path = native.workspace / "loader-receipt.json"
        if job["state"] == "queued":
            native.materialize()
            parent = native.current_parent(evidence["parent_generation"])
            if digest(go_canonical_json_bytes(parent)) != parent_sha or loader_path.exists():
                raise Blocked("community_native_stage_parent_or_workspace_differs")
            generation = None

            def reserve(generation_id):
                nonlocal generation, job
                generation = generation_id
                intent = {"generation": generation, "parent_sha256": parent_sha, "preflight_job_id": preflight_job_id}
                job = jobs.advance(job, "running", signed_receipt(key, job, "running", intent))

            raw, projection = native.load_candidate(reserve, expected_parent=parent)
            receipt = strict_json(raw)
            if (generation != receipt["generation"] or receipt["previous_generation"] != parent["generation"]
                    or projection["generation"] != generation
                    or projection["projection_sha256"] != receipt["cdn_projection_sha256"]):
                raise Blocked("community_native_stage_generation_differs")
            save(loader_path, raw)
            ready = {"generation": generation, "parent_sha256": parent_sha, "preflight_job_id": preflight_job_id,
                     "loader_receipt_sha256": digest(raw), "projection_sha256": projection["projection_sha256"],
                     "publication_executed": False}
            job = jobs.advance(job, "validated", signed_receipt(key, job, "validated", ready))
        if job["state"] != "validated":
            raise Blocked("community_native_stage_checkpoint_unknown")
        stored = verify_receipt(key, job["receipt"])
        if (stored["stage"] != "validated" or stored["request"] != job["request"]
                or digest(read_bounded(loader_path, MAX_HANDOFF)) != stored["evidence"]["loader_receipt_sha256"]):
            raise Blocked("community_native_stage_checkpoint_differs")
        summary = stored["evidence"]
        projection_bytes = read_bounded(native.workspace / "candidate-cdn-projection.json", 16 << 20)
        projection = strict_json(projection_bytes)
        if (projection["generation"] != summary["generation"]
                or projection["projection_sha256"] != summary["projection_sha256"]):
            raise Blocked("community_native_stage_projection_differs")
        public_rows = read_bounded(native.capture_public_rows(summary["generation"]), MAX_PUBLIC_BYTES)
        artifacts = {"projection_file_sha256": digest(projection_bytes), "public_rows_sha256": digest(public_rows)}
        if "artifacts" in summary:
            if artifacts != summary["artifacts"]:
                raise Blocked("community_native_stage_artifacts_changed")
            return job
        ready = signed_receipt(key, job, "validated", {**summary, "artifacts": artifacts})
        return jobs.advance(job, "validated", ready)


def scheduled_candidate_transfer(job, key, workspace):
    """Read the public export inputs on the server that owns the stage receipt."""
    if (job["state"] != "validated" or job["request"]["job_type"] != COMMUNITY_NATIVE_STAGE_JOB
            or job["request"]["target_environment"] != "production"):
        raise Blocked("regular_community_stage_differs")
    receipt = verify_receipt(key, job["receipt"])
    if receipt["stage"] != "validated" or receipt["request"] != job["request"]:
        raise Blocked("regular_community_stage_receipt_differs")
    stage = receipt["evidence"]
    if (stage["publication_executed"] is not False
            or stage["parent_sha256"] != job["request"]["expected_parent_generation"]
            or "artifacts" not in stage):
        raise Blocked("regular_community_stage_incomplete")
    files = {"loader-receipt.json": read_bounded(workspace / "loader-receipt.json", MAX_HANDOFF),
             "candidate-cdn-projection.json": read_bounded(workspace / "candidate-cdn-projection.json", 16 << 20),
             "candidate-public-rows.jsonl": read_bounded(workspace / "candidate-public-rows.jsonl", MAX_PUBLIC_BYTES)}
    hashes = {"loader-receipt.json": stage["loader_receipt_sha256"],
              "candidate-cdn-projection.json": stage["artifacts"]["projection_file_sha256"],
              "candidate-public-rows.jsonl": stage["artifacts"]["public_rows_sha256"]}
    if any(digest(content) != hashes[name] for name, content in files.items()):
        raise Blocked("regular_community_stage_artifacts_changed")
    return {"stage_job_id": job["job_id"], "stage_receipt_sha256": digest(canonical(job["receipt"])),
            "generation": stage["generation"], "parent_sha256": stage["parent_sha256"], "file_sha256": hashes}, files
