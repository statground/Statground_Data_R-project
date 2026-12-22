"""Release a verified Community generation against an isolated TEST authority."""

import re

from export_community_cdn import go_canonical_json_bytes
from owned_publication import (Blocked, COMMUNITY_RELEASE_JOB, COMMUNITY_STAGE_JOB, canonical, digest,
                               private_path, signed_receipt, strict_json, verify_receipt)
from webr_community_candidate_stage import require_test_endpoints


def release_artifacts(stage_receipt, proof_sha256, cdn_commit, parent_sha256):
    return {"artifact_sha256": digest(canonical(stage_receipt)),
            "manifest_sha256": digest(canonical({"cdn_commit": cdn_commit, "proof_sha256": proof_sha256})),
            "expected_parent_generation": parent_sha256}


def check_release_readback(publisher, inventory, generation, cdn_base, cdn_proof, release):
    live = publisher.latest_state()
    if (live.generation_id != generation or live.cdn_base_url != cdn_base
            or live.cdn_content_hash != cdn_proof["content_hash"] or live.fence_token != release["fence_token"]):
        raise Blocked("community_candidate_release_pointer_differs")
    authority_sha256 = digest(go_canonical_json_bytes(live.authority()))
    readers = publisher.discover_readers(inventory)
    if (len(readers) != len(inventory.readers)
            or any(state.phase != "steady" or not state.admission_open
                   or state.serving_authority_sha256 != authority_sha256
                   or state.last_finalized_transition_id != release["transition_id"] for state in readers)):
        raise Blocked("community_candidate_release_readers_differ")
    return authority_sha256


def release_candidate(jobs, key, request, stage_job_id, proof_path, cdn_commit, inventory, publisher, *, timeout=90):
    if request.get("job_type") != COMMUNITY_RELEASE_JOB or request.get("target_environment") != "testgo":
        raise Blocked("community_candidate_release_test_only")
    if not isinstance(cdn_commit, str) or not re.fullmatch(r"[a-f0-9]{40}", cdn_commit):
        raise Blocked("community_candidate_release_cdn_commit")
    staged = jobs.get(stage_job_id)
    if staged is None or staged["state"] != "test_verified" or staged["request"]["job_type"] != COMMUNITY_STAGE_JOB:
        raise Blocked("community_candidate_release_stage_missing")
    receipt = verify_receipt(key, staged["receipt"])
    if (receipt["request"] != staged["request"] or receipt["stage"] != "test_verified"
            or any(receipt["request"][field] != request.get(field) for field in (
                "app", "commit_sha", "repository", "run_key", "target_environment", "content_ids", "expected_parent_generation",
            ))):
        raise Blocked("community_candidate_release_stage_differs")
    evidence = receipt["evidence"]
    generation = evidence["generation"]
    parent = request["expected_parent_generation"]
    with private_path(proof_path).open("rb") as file:
        raw_proof = file.read(65537)
    if not raw_proof or len(raw_proof) > 65536:
        raise Blocked("community_candidate_release_proof_size")
    cdn = strict_json(raw_proof)
    if (not isinstance(cdn, dict) or cdn.get("generation") != generation or cdn.get("complete") is not True
            or cdn.get("item_count") != evidence["cdn_rows"] or cdn.get("identity_hash") != evidence["cdn_identity_hash"]):
        raise Blocked("community_candidate_release_proof_differs")
    for field, value in release_artifacts(staged["receipt"], digest(raw_proof), cdn_commit, parent).items():
        if request.get(field) != value:
            raise Blocked("community_candidate_release_artifact_differs")
    cdn_base = "https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@" + cdn_commit
    job, _ = jobs.submit(request)
    lock = jobs.lock(job["job_id"])
    if lock is None:
        return {"state": "running", "job_id": job["job_id"]}
    with lock:
        job = jobs.get(job["job_id"])
        if job["state"] == "applying":
            return jobs.advance(job, "blocked", reason="community_candidate_release_outcome_requires_reconciliation")
        if job["state"] == "blocked":
            return job
        if job["state"] not in {"queued", "running", "validated", "test_verified", "applied", "live_verified"}:
            raise Blocked("community_candidate_release_unknown_checkpoint")
        require_test_endpoints(publisher, evidence["test_scope"])
        if job["state"] == "queued":
            job = jobs.advance(job, "running")
        if job["state"] == "running":
            sql_proof, _, live = publisher.preflight(generation, proof_path, cdn_base)
            if (digest(canonical(sql_proof.shared())) != evidence["native_proof_sha256"]
                    or digest(go_canonical_json_bytes(live.authority())) != parent):
                raise Blocked("community_candidate_release_preflight_differs")
            ready = {"stage_job_id": stage_job_id, "generation": generation, "cdn_commit": cdn_commit}
            job = jobs.advance(job, "validated", signed_receipt(key, job, "validated", ready))
        if job["state"] in {"validated", "test_verified", "applied", "live_verified"}:
            saved = verify_receipt(key, job["receipt"])
            if saved["request"] != job["request"] or saved["stage"] != job["state"]:
                raise Blocked("community_candidate_release_checkpoint_differs")
            ready = saved["evidence"]
        if job["state"] == "validated":
            job = jobs.advance(job, "test_verified", signed_receipt(key, job, "test_verified", ready))
        if job["state"] == "test_verified":
            job = jobs.advance(job, "applying")
            release = publisher.publish(generation, proof_path, cdn_base, inventory, timeout, expected_parent_sha256=parent)
            if (release.get("status") != "released" or release.get("withdrawal_ack") is not True
                    or release.get("generation") != generation or release.get("reader_count") != len(inventory.readers)
                    or not release.get("transition_id") or not release.get("pointer_id") or not release.get("fence_token")):
                raise Blocked("community_candidate_release_receipt_differs")
            ready = {**ready, "publication": release}
            job = jobs.advance(job, "applied", signed_receipt(key, job, "applied", ready))
        authority = check_release_readback(publisher, inventory, generation, cdn_base, cdn, ready["publication"])
        if job["state"] == "applied":
            ready = {**ready, "serving_authority_sha256": authority}
            job = jobs.advance(job, "live_verified", signed_receipt(key, job, "live_verified", ready))
        elif authority != ready["serving_authority_sha256"]:
            raise Blocked("community_candidate_release_authority_differs")
        return job
