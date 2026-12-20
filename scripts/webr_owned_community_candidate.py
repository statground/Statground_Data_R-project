"""Persist one admitted Community candidate and seal its export inputs."""

import os
import socket

from dump_community_generation_rows import dump_rows
from materialize_community_publication_runtime import private_owner_bytes, write_owner_only
from owned_publication import Blocked, canonical, digest, private_path, signed_receipt, strict_json, verify_receipt


FILES = {
    "loader-receipt.json": 64 << 10,
    "candidate-cdn-projection.json": 16 << 20,
    "candidate-public-rows.jsonl": 64 << 20,
    "locale-parent.json": 64 << 10,
}
INTENT = "candidate-load-intent.json"
HANDOFF = "candidate-handoff.json"


def require_isolated_network():
    if {name for _, name in socket.if_nameindex()} != {"lo"}:
        raise Blocked("native_candidate_write_requires_isolated_network")


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def candidate_directory(jobs, job):
    return jobs.root / job["job_id"]


def candidate_receipt(key, job, root):
    receipt = strict_json(private_owner_bytes(root / HANDOFF, 64 << 10))
    signed = verify_receipt(key, receipt)
    if (signed["job_id"] != job["job_id"] or signed["request"] != job["request"]
            or signed["stage"] != "applied" or signed["evidence"]["scope"] != "native-isolated-test"):
        raise Blocked("candidate_handoff_identity")
    expected = signed["evidence"]["candidate_handoff"]["files"]
    if expected != {name: digest(private_owner_bytes(root / name, limit)) for name, limit in FILES.items()}:
        raise Blocked("candidate_handoff_bytes_changed")
    if job["state"] == "applied" and receipt != job["receipt"]:
        raise Blocked("candidate_handoff_checkpoint_changed")
    if job["state"] == "test_verified":
        admitted = verify_receipt(key, job["receipt"])["evidence"]
        if signed["evidence"] != {**admitted, "candidate_handoff": signed["evidence"]["candidate_handoff"]}:
            raise Blocked("candidate_admission_changed")
    return receipt


def resume_candidate(jobs, key, job):
    root = candidate_directory(jobs, job)
    if os.path.lexists(root / HANDOFF):
        private_path(root, directory=True)
        receipt = candidate_receipt(key, job, root)
        return job if job["state"] == "applied" else jobs.advance(job, "applied", receipt)
    if job["state"] == "applied":
        raise Blocked("candidate_handoff_missing")
    if os.path.lexists(root / INTENT):
        raise Blocked("candidate_load_outcome_unknown")
    return None


def store_candidate(jobs, key, job, admitted, candidate, loader, loader_module, publisher, client, config):
    require_isolated_network()
    evidence = verify_receipt(key, job["receipt"])["evidence"]
    plan = evidence["candidate_plan"]
    if (job["state"] != "test_verified" or evidence["scope"] != "native-isolated-test"
            or evidence != admitted or candidate.generation != plan["generation"]
            or candidate.source_sha256 != plan["source_sha256"]):
        raise Blocked("candidate_admission_changed")
    writer = jobs.lock("community-native-isolated-candidate-writer")
    if writer is None:
        raise Blocked("candidate_writer_busy")
    with writer:
        existing = resume_candidate(jobs, key, job)
        if existing is not None:
            return existing
        active = loader.publisher.latest_state().authority()
        if publisher.canonical_json_hash(active) != evidence["parent_authority_sha256"]:
            raise Blocked("candidate_parent_changed")
        root = candidate_directory(jobs, job)
        root.mkdir(mode=0o700, exist_ok=True)
        private_path(root, directory=True)
        if any(root.iterdir()):
            raise Blocked("candidate_handoff_files_unexpected")
        write_owner_only(root / INTENT, canonical({
            "job_id": job["job_id"], "generation": candidate.generation,
            "source_sha256": candidate.source_sha256, "admission_sha256": digest(canonical(job["receipt"])),
        }))
        sync_directory(root)
        sync_directory(jobs.root)

        try:
            proof = loader.load(candidate)
        except publisher.PublishError:
            raise Blocked("candidate_native_load_unconfirmed") from None
        if (proof.row_count != plan["row_count"] or proof.visible_row_count != plan["visible_row_count"]
                or proof.cdn_item_count != plan["cdn_item_count"]):
            raise Blocked("candidate_stored_counts_changed")
        try:
            projection = loader_module.candidate_cdn_projection(candidate, proof)
            loader_module.write_private_projection(root / "candidate-cdn-projection.json", projection)
        except publisher.PublishError:
            raise Blocked("candidate_projection_unconfirmed") from None
        receipt = {
            **plan, "status": "candidate_loaded", "cdn_identity_hash": proof.cdn_identity_hash,
            "withdrawal_revision": proof.withdrawal_revision,
            "account_authority_revision": proof.account_authority_revision,
            "category_authority_revision": proof.category_authority_revision,
            "cdn_projection_sha256": projection["projection_sha256"],
        }
        write_owner_only(root / "loader-receipt.json", canonical(receipt))
        write_owner_only(root / "locale-parent.json", canonical(active))
        dumped = dump_rows(client, config, candidate.generation, root / "candidate-public-rows.jsonl")
        if dumped["row_count"] != proof.cdn_item_count:
            raise Blocked("candidate_export_count_changed")
        files = {name: digest(private_owner_bytes(root / name, limit)) for name, limit in FILES.items()}
        handoff = {"generation": candidate.generation, "parent_authority_sha256": evidence["parent_authority_sha256"],
                   "files": files}
        applied = signed_receipt(key, job, "applied", {**evidence, "candidate_handoff": handoff})
        write_owner_only(root / HANDOFF, canonical(applied))
        sync_directory(root)
        return jobs.advance(job, "applied", applied)
