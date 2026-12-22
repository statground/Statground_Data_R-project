"""Stage one Community snapshot in TEST through the existing SQL loader."""

import re

from owned_publication import Blocked, COMMUNITY_STAGE_JOB, canonical, digest, signed_receipt, verify_receipt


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
