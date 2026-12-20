"""Persist one admitted Community candidate and seal its export inputs."""

from dataclasses import asdict
from datetime import datetime
from hashlib import sha256
import os
from pathlib import Path
import socket
from tempfile import TemporaryDirectory

from dump_community_generation_rows import dump_rows
from materialize_community_publication_runtime import private_owner_bytes, write_owner_only
from owned_publication import (
    COMMUNITY_ADMISSION_JOB, HEX, Blocked, Jobs, canonical, digest, matches,
    private_path, signed_receipt, strict_json, verify_receipt,
)


FILES = {
    "loader-receipt.json": 64 << 10,
    "candidate-cdn-projection.json": 16 << 20,
    "candidate-public-rows.jsonl": 64 << 20,
    "locale-parent.json": 64 << 10,
}
INTENT = "candidate-load-intent.json"
HANDOFF = "candidate-handoff.json"
SNAPSHOT_TIMES = {"created_at", "updated_at", "youtube_publish_date", "sort_created_at", "sort_youtube_at"}
REVISIONS = ("withdrawal_revision", "account_authority_revision", "category_authority_revision")


def require_isolated_network():
    if {name for _, name in socket.if_nameindex()} != {"lo"}:
        raise Blocked("native_candidate_write_requires_isolated_network")


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def job_directory(jobs, job):
    return jobs.root / job["job_id"]


def candidate_directory(jobs, job):
    root = job_directory(jobs, job)
    return root if os.path.lexists(root / HANDOFF) else root / "export"


def candidate_attempted(jobs, job):
    return os.path.lexists(job_directory(jobs, job) / INTENT)


def snapshot_sha256(rows, fields):
    # Compare the values ClickHouse stores. JSONEachRow may quote 64-bit
    # integers, and the snapshot dates have millisecond precision.
    def value(field, item):
        if item is None:
            return None
        if field in SNAPSHOT_TIMES:
            return datetime.fromisoformat(item).isoformat(sep=" ", timespec="milliseconds")
        return str(item)

    result = sha256()
    for row in sorted(rows, key=lambda row: row["identity"]):
        result.update(canonical([value(field, row[field]) for field in fields]))
        result.update(b"\n")
    return result.hexdigest()


def verify_candidate_handoff(key, job, root):
    receipt = strict_json(private_owner_bytes(root / HANDOFF, 64 << 10))
    signed = verify_receipt(key, receipt)
    if (signed["job_id"] != job["job_id"] or signed["request"] != job["request"]
            or signed["stage"] != "applied" or signed["evidence"]["scope"] != "native-isolated-test"):
        raise Blocked("candidate_handoff_identity")
    expected = signed["evidence"]["candidate_handoff"]["files"]
    inputs = {name: private_owner_bytes(root / name, limit) for name, limit in FILES.items()}
    if expected != {name: digest(body) for name, body in inputs.items()}:
        raise Blocked("candidate_handoff_bytes_changed")
    if job["state"] == "applied" and receipt != job["receipt"]:
        raise Blocked("candidate_handoff_checkpoint_changed")
    if job["state"] == "test_verified":
        admitted = verify_receipt(key, job["receipt"])["evidence"]
        if signed["evidence"] != {**admitted, "candidate_handoff": signed["evidence"]["candidate_handoff"]}:
            raise Blocked("candidate_admission_changed")
    return receipt, inputs


def read_candidate_export(state, key_path, job_id):
    require_isolated_network()
    if not matches(HEX, job_id):
        raise Blocked("candidate_export_job_id")
    state = private_path(Path(state), directory=True)
    private_path(state / "jobs.sqlite3")
    key = private_owner_bytes(Path(key_path), 32)
    if len(key) != 32:
        raise Blocked("candidate_export_receipt_key")
    jobs = Jobs(state, native_admission=True)
    job = jobs.get(job_id)
    if not job or job["state"] != "applied" or job["request"]["job_type"] != COMMUNITY_ADMISSION_JOB:
        raise Blocked("candidate_export_not_applied")
    root = private_path(candidate_directory(jobs, job), directory=True)
    receipt, inputs = verify_candidate_handoff(key, job, root)
    return receipt["evidence"]["candidate_handoff"], inputs


def resume_candidate(jobs, key, job):
    root = candidate_directory(jobs, job)
    if os.path.lexists(root / HANDOFF):
        private_path(root, directory=True)
        receipt, _ = verify_candidate_handoff(key, job, root)
        return job if job["state"] == "applied" else jobs.advance(job, "applied", receipt)
    if job["state"] == "applied":
        raise Blocked("candidate_handoff_missing")
    if os.path.lexists(root):
        raise Blocked("candidate_handoff_missing")
    return None


def recover_candidate(key, job, root, plan, loader, loader_module, publisher):
    record = strict_json(private_owner_bytes(root / INTENT, 64 << 10))
    try:
        receipt = verify_receipt(key, record)
    except Blocked:
        raise Blocked("candidate_load_outcome_unknown") from None
    intent = receipt["evidence"]
    if (receipt["job_id"] != job["job_id"] or receipt["request"] != job["request"]
            or receipt["stage"] != "test_verified"
            or intent["admission_sha256"] != digest(canonical(job["receipt"]))):
        raise Blocked("candidate_intent_changed")
    generation = plan["generation"]
    try:
        proof = loader.publisher.evidence(generation)
        rows = loader.client.query(loader.coordinator, loader_module.CURRENT_SNAPSHOT_SQL, {"generation": generation})
    except publisher.PublishError:
        raise Blocked("candidate_load_outcome_unknown") from None
    try:
        matched = (len(rows) == plan["row_count"]
                   and snapshot_sha256(rows, loader_module.SNAPSHOT_FIELDS) == intent["snapshot_sha256"])
    except (KeyError, TypeError, ValueError):
        matched = False
    if not matched:
        raise Blocked("candidate_stored_snapshot_changed")
    return loader_module.Candidate(
        generation=generation, rows=tuple(rows), source_sha256=plan["source_sha256"],
        dimension=loader_module.DimensionEvidence(**intent["dimension"]),
        previous_generation=plan["previous_generation"], **intent["revisions"],
    ), proof


def store_candidate(jobs, key, job, admitted, candidate, loader, loader_module, publisher, client, config):
    require_isolated_network()
    evidence = verify_receipt(key, job["receipt"])["evidence"]
    plan = evidence["candidate_plan"]
    if (job["state"] != "test_verified" or evidence["scope"] != "native-isolated-test"
            or candidate is not None and (evidence != admitted or candidate.generation != plan["generation"]
                                         or candidate.source_sha256 != plan["source_sha256"])):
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
        root = job_directory(jobs, job)
        root.mkdir(mode=0o700, exist_ok=True)
        private_path(root, directory=True)
        if candidate_attempted(jobs, job):
            candidate, proof = recover_candidate(key, job, root, plan, loader, loader_module, publisher)
        else:
            if candidate is None or any(root.iterdir()):
                raise Blocked("candidate_handoff_files_unexpected")
            intent = signed_receipt(key, job, "test_verified", {
                "admission_sha256": digest(canonical(job["receipt"])),
                "snapshot_sha256": snapshot_sha256(candidate.rows, loader_module.SNAPSHOT_FIELDS),
                "dimension": asdict(candidate.dimension),
                "revisions": {name: getattr(candidate, name) for name in REVISIONS},
            })
            write_owner_only(root / INTENT, canonical(intent))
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
        except publisher.PublishError:
            raise Blocked("candidate_projection_unconfirmed") from None
        receipt = {
            **plan, "status": "candidate_loaded", "cdn_identity_hash": proof.cdn_identity_hash,
            "withdrawal_revision": proof.withdrawal_revision,
            "account_authority_revision": proof.account_authority_revision,
            "category_authority_revision": proof.category_authority_revision,
            "cdn_projection_sha256": projection["projection_sha256"],
        }
        with TemporaryDirectory(prefix="candidate-export-", dir=jobs.root) as directory:
            stage = Path(directory)
            loader_module.write_private_projection(stage / "candidate-cdn-projection.json", projection)
            write_owner_only(stage / "loader-receipt.json", canonical(receipt))
            write_owner_only(stage / "locale-parent.json", canonical(active))
            dumped = dump_rows(client, config, candidate.generation, stage / "candidate-public-rows.jsonl")
            if dumped["row_count"] != proof.cdn_item_count:
                raise Blocked("candidate_export_count_changed")
            files = {name: digest(private_owner_bytes(stage / name, limit)) for name, limit in FILES.items()}
            handoff = {"generation": candidate.generation, "parent_authority_sha256": evidence["parent_authority_sha256"],
                       "files": files}
            applied = signed_receipt(key, job, "applied", {**evidence, "candidate_handoff": handoff})
            write_owner_only(stage / HANDOFF, canonical(applied))
            sync_directory(stage)
            stage.rename(root / "export")
            sync_directory(root)
        return jobs.advance(job, "applied", applied)
