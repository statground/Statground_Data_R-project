"""Verify an already released editorial selection without access to the publisher."""

import argparse
import contextlib
import fcntl
import io
import json
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory, TemporaryFile
import time
from types import SimpleNamespace
from uuid import UUID
from zipfile import BadZipFile

from community_editorial_handoff import SignedEditorialInput, editorial_path, read_handoff, read_settings
from export_community_cdn import go_canonical_json_bytes
from materialize_community_publication_runtime import (
    RuntimeInputError, SQL_SHA, native_preflight, prelease_source_selection, private_owner_bytes, write_owner_only,
)
from owned_publication import Blocked, HEX, canonical, digest, matches, private_path, strict_json
from owned_publication_workers import command, exact_repo, materialize, source_file
from qualify_webr_community_locales import COMMIT, LOCALES, PUBLIC_ORIGINS, REPOSITORY, SELECTION, receipt_artifact
from webr_community_publication_fallback import FallbackError, require_live_locale_parent


VERIFIER_COMMIT = "6b12c8793c8500ba2cdc5378404df70a30169929"
RECORDED_VERIFIER_COMMITS = frozenset({VERIFIER_COMMIT, "c3876e7e7564b4dc076b959d9f7d4c6b25337b56"})
TOOLS = ("verify_testgo.py", "inventory.py", "prepare.py")
PLAN = "editorial-readback-plan.json"
SCHEMA = "webr.r-community.editorial-postflight.v1"
PRELEASE_SCHEMA = "webr.r-community.editorial-prelease.v1"
WORKFLOW_PREFLIGHT = "publisher-preflight.json"
PRELEASE = "editorial-publisher-preflight.json"
PUBLICATION_INTENT_SCHEMA = "webr.r-community.editorial-publication-intent.v1"
PUBLICATION_INTENTS = "publication-intents"
STATUS_SCHEMA = "webr.r-community.editorial-publication-status.v1"
NATIVE_RECEIPT = "native-receipt.json"
RESULT = "verified.json"
SLUG = re.compile(r"[a-z0-9-]+")
READBACK_LIMIT_SECONDS = 300
MAX_RECORD_BYTES = 16 * 1024 * 1024


def read_record(path):
    body = private_owner_bytes(path, MAX_RECORD_BYTES)
    return strict_json(body), digest(body)


def journal_identity(path, *, create=False):
    path = editorial_path(path)
    private_path(path.parent, directory=True)
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    current = private_path(path, directory=True).stat()
    return {"path": str(path), "device": current.st_dev, "inode": current.st_ino}


def prepare_batch(kind, settings, export):
    prefix = "locale" if kind == "locales" else "workshop_cover"
    if isinstance(settings, SignedEditorialInput):
        if (export[f"{prefix}_test_job_id"] != settings.entry["test_job_id"]
                or export[f"{prefix}_candidate_sha256"] != settings.entry["candidate_sha256"]):
            raise Blocked("community_postflight_export_job")
        exact_repo(settings.repo, REPOSITORY, VERIFIER_COMMIT)
        return plan_batch(kind, settings.repo, settings.entry["source_commit"], settings.selection,
                          settings.candidate["test_article_locale_sha256"])
    job = settings["test_job_id"]
    if export[f"{prefix}_test_job_id"] != job or not matches(SELECTION, settings["selection"]):
        raise Blocked("community_postflight_export_job")
    state = private_path(Path(settings["state"]).absolute(), directory=True)
    key = private_path(state / "receipt.key").read_bytes()
    signed, artifact = receipt_artifact(state, key, job, {"test_verified"})
    tested = signed["evidence"]["test_readback"]
    if tested["origin"] != "https://testgo.web-r.org" or tested["scope"] != "live-test":
        raise Blocked("community_postflight_test_scope")
    repo = private_path(state / "git", directory=True)
    commit = signed["request"]["commit_sha"]
    exact_repo(repo, REPOSITORY, commit)
    exact_repo(repo, REPOSITORY, VERIFIER_COMMIT)
    selection = strict_json(source_file(repo, commit, settings["selection"]))
    if selection != strict_json(artifact.files()["community-test-selection.json"]):
        raise Blocked("community_postflight_selection")
    if set(selection["community_uuids"] + selection["existing_workshop_cover_ids"]) != set(tested["ids"]):
        raise Blocked("community_postflight_content_binding")
    return plan_batch(kind, repo, commit, selection, tested["article_locale_sha256"])


def plan_batch(kind, repo, commit, selection, hashes):
    articles, covers = selection["community_uuids"], selection["existing_workshop_cover_ids"]
    if ((bool(articles), bool(covers)) != (kind == "locales", kind == "covers")
            or set(hashes) != set(articles) or any(set(fields) != LOCALES for fields in hashes.values())):
        raise Blocked("community_postflight_content_binding")
    return {"repo": str(repo), "source_commit": commit, "selection": selection, "locale_hashes": hashes}


def prepare(runtime, handoff, *, expected_export_sha=None):
    export, export_sha = read_settings(runtime / "community-export.json")
    if expected_export_sha is not None and export_sha != expected_export_sha:
        raise Blocked("community_prelease_stage_changed")
    if export.get("editorial_handoff_status") != "selected":
        return {"status": "not_selected"}
    cdn, cdn_sha = read_settings(runtime / "community-cdn-verified.json")
    if (cdn["status"] != "verified" or cdn["generation"] != export["generation"]
            or not matches(COMMIT, cdn["commit_sha"]) or cdn.get("workshop_complete") is not True):
        raise Blocked("community_postflight_cdn_receipt")
    inputs, provenance = read_handoff(handoff, export["locale_parent_authority"])
    if not inputs or provenance != {k: export[k] for k in provenance}:
        raise Blocked("community_postflight_handoff_changed")
    if "locales" in inputs and cdn.get("locale_complete") is not True:
        raise Blocked("community_postflight_cdn_locales")
    batches = {kind: prepare_batch(kind, settings, export) for kind, settings in inputs.items()}
    journal = handoff.parent / "editorial-readbacks"
    identity = journal_identity(journal, create=True)
    # The reader receipt must survive the publisher's temporary runtime cleanup.
    # Probe the private journal before allowing the publisher to act.
    with TemporaryFile(dir=journal) as probe:
        probe.write(b"Community release readback")
        probe.flush()
        os.fsync(probe.fileno())
    plan = {"schema": SCHEMA, "generation": export["generation"], "cdn_commit": cdn["commit_sha"],
            "verifier_commit": VERIFIER_COMMIT, "handoff_sha256": provenance["editorial_handoff_sha256"],
            "journal": identity, "batches": batches}
    if "editorial_transfer_receipt_sha256" in provenance:
        plan["staging"] = signed_stage_binding(export, export_sha, cdn, cdn_sha)
    path = runtime / PLAN
    try:
        write_owner_only(path, canonical(plan))
    except FileExistsError:
        if read_record(path)[0] != plan:
            raise Blocked("community_prelease_stage_changed") from None
    return {"status": "prepared", "batches": sorted(inputs)}


def signed_stage_binding(export, export_sha, cdn, cdn_sha):
    transfer_sha = export.get("editorial_transfer_receipt_sha256")
    parent = export.get("locale_parent_authority")
    proof_sha = cdn.get("proof_sha256")
    if (export.get("editorial_handoff_status") != "selected" or cdn.get("status") != "verified"
            or export.get("generation_complete") is not True or cdn.get("workshop_complete") is not True
            or cdn["generation"] != export["generation"] or type(export["generation_item_count"]) is not int
            or type(cdn["item_count"]) is not int or cdn["item_count"] != export["generation_item_count"]
            or not all(matches(HEX, value) for value in (transfer_sha, parent, proof_sha))):
        raise Blocked("community_prelease_stage_binding")
    return {"transfer_receipt_sha256": transfer_sha, "parent_authority": parent, "proof_sha256": proof_sha,
            "export_sha256": export_sha, "cdn_receipt_sha256": cdn_sha}


def check_signed_stage(plan, export, export_sha, cdn, cdn_sha):
    binding = signed_stage_binding(export, export_sha, cdn, cdn_sha)
    if (plan.get("schema") != SCHEMA or plan.get("verifier_commit") != VERIFIER_COMMIT
            or plan.get("staging") != binding or plan["generation"] != cdn["generation"]
            or plan["cdn_commit"] != cdn["commit_sha"] or plan["handoff_sha256"] != export["editorial_handoff_sha256"]
            or ("locales" in plan["batches"] and cdn.get("locale_complete") is not True)):
        raise Blocked("community_prelease_stage_changed")
    return binding


def prelease(runtime, source_sha, runner_temp, proof_path, client_archive):
    plan, plan_sha = read_record(runtime / PLAN)
    export, export_sha = read_settings(runtime / "community-export.json")
    cdn, cdn_sha = read_settings(runtime / "community-cdn-verified.json")
    binding = check_signed_stage(plan, export, export_sha, cdn, cdn_sha)
    parent, parent_sha = read_record(runtime / "locale-parent.json")
    proof, proof_sha = read_settings(proof_path)
    if (digest(go_canonical_json_bytes(parent)) != binding["parent_authority"]
            or parent.get("generation") != export["locale_parent_generation"]):
        raise Blocked("community_prelease_parent_changed")
    if (binding["proof_sha256"] != proof_sha or proof["generation"] != plan["generation"]
            or proof["complete"] is not True or proof["item_count"] != cdn["item_count"]
            or proof["identity_hash"] != export["generation_identity_hash"]
            or proof["content_hash"] != export["generation_content_hash"]):
        raise Blocked("community_prelease_proof_changed")
    report = native_preflight(SimpleNamespace(source_sha=source_sha, runner_temp=runner_temp,
                                              generation=plan["generation"], expected_parent_generation=parent["generation"],
                                              cdn_commit=plan["cdn_commit"], cdn_proof=proof_path,
                                              cdn_proof_sha256=proof_sha, client_archive=client_archive))
    require_live_locale_parent(binding["parent_authority"])
    for name, expected in ((PLAN, plan_sha), ("community-export.json", export_sha),
                           ("community-cdn-verified.json", cdn_sha), ("locale-parent.json", parent_sha)):
        if read_record(runtime / name)[1] != expected:
            raise Blocked("community_prelease_stage_changed")
    return persist_prelease(runtime, report, plan_sha, binding)


def bind_workflow_prelease(runtime, source_sha, proof_path):
    export, export_sha = read_settings(runtime / "community-export.json")
    if export.get("editorial_handoff_status") != "selected" or "editorial_transfer_receipt_sha256" not in export:
        return {"status": "not_selected"}
    plan, plan_sha = read_record(runtime / PLAN)
    cdn, cdn_sha = read_settings(runtime / "community-cdn-verified.json")
    binding = check_signed_stage(plan, export, export_sha, cdn, cdn_sha)
    parent, _ = read_record(runtime / "locale-parent.json")
    if (digest(go_canonical_json_bytes(parent)) != binding["parent_authority"]
            or parent.get("generation") != export["locale_parent_generation"]):
        raise Blocked("community_prelease_parent_changed")
    proof, proof_sha = read_settings(proof_path)
    if proof_sha != binding["proof_sha256"] or proof["generation"] != plan["generation"]:
        raise Blocked("community_prelease_proof_changed")
    report, report_sha = read_record(runtime / WORKFLOW_PREFLIGHT)
    readers = report.get("reader_count") if isinstance(report, dict) else None
    if (type(readers) is not int or readers <= 0 or report.get("status") != "preflight_pass"
            or report.get("generation") != plan["generation"]
            or report.get("current_generation") != parent["generation"]
            or report.get("orphan_bootstrap_ready") is not False):
        raise Blocked("community_prelease_reader_receipt_changed")
    selected = prelease_source_selection(source_sha)
    result = {"status": "preflight_pass", "source_sha": source_sha, "sql_sha": SQL_SHA,
              "bundle_sha256": selected["bundle_sha256"], "generation": plan["generation"],
              "current_generation": parent["generation"], "cdn_commit": plan["cdn_commit"],
              "cdn_proof_sha256": proof_sha, "reader_count": readers, "workflow_preflight_sha256": report_sha}
    return persist_prelease(runtime, result, plan_sha, binding)


def persist_prelease(runtime, report, plan_sha, binding):
    result = {**report, "schema": PRELEASE_SCHEMA, "postflight_plan_sha256": plan_sha, "staging": binding}
    path = runtime / PRELEASE
    try:
        write_owner_only(path, canonical(result))
    except FileExistsError:
        if read_record(path)[0] != result:
            raise Blocked("community_prelease_receipt_changed") from None
    return result


def nonzero_uuid(value):
    parsed = UUID(str(value))
    if str(parsed) != value or not parsed.int:
        raise Blocked("community_postflight_release_identity")
    return value


def release_identity(receipt, plan):
    if (receipt.get("status") not in {"released", "already_released"} or receipt["generation"] != plan["generation"]
            or receipt.get("withdrawal_ack") is not True
            or any(type(receipt.get(key)) is not int or receipt[key] <= 0 for key in ("reader_count", "fence_token"))):
        raise Blocked("community_postflight_unreleased")
    if receipt["status"] == "released":
        for key in ("marker_id", "pointer_id"):
            nonzero_uuid(receipt[key])
    return {key: nonzero_uuid(receipt[key]) for key in ("transition_id", "ack_uuid")}


def signed_publication_operands(argv, plan):
    allowed = {"--generation", "--cdn-proof", "--cdn-base-url", "--reader-inventory",
               "--reader-timeout-seconds", "--clickhouse-client"}
    if not argv or argv[0] != "publish" or len(argv) % 2 != 1:
        raise Blocked("community_publication_operands")
    options = {}
    for option, value in zip(argv[1::2], argv[2::2]):
        if option == "--endpoint":
            continue
        if option in options or option not in allowed:
            raise Blocked("community_publication_operands")
        options[option] = value
    cdn = f"https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@{plan['cdn_commit']}"
    if set(options) != allowed or options["--generation"] != plan["generation"] or options["--cdn-base-url"] != cdn:
        raise Blocked("community_publication_operands")
    _, checksum = read_settings(Path(options["--cdn-proof"]))
    if checksum != plan["staging"]["proof_sha256"]:
        raise Blocked("community_prelease_proof_changed")


def required_prelease(runtime, plan, plan_sha, parent_generation, source_sha, bundle_sha256):
    if not matches(COMMIT, source_sha) or not matches(HEX, bundle_sha256):
        raise Blocked("community_prelease_source_unbound")
    try:
        receipt, receipt_sha = read_record(runtime / PRELEASE)
    except FileNotFoundError:
        raise Blocked("community_prelease_receipt_missing") from None
    expected = {"schema": PRELEASE_SCHEMA, "status": "preflight_pass", "source_sha": source_sha, "sql_sha": SQL_SHA,
                "bundle_sha256": bundle_sha256, "generation": plan["generation"], "current_generation": parent_generation,
                "cdn_commit": plan["cdn_commit"], "cdn_proof_sha256": plan["staging"]["proof_sha256"],
                "postflight_plan_sha256": plan_sha, "staging": plan["staging"]}
    readers = receipt.get("reader_count") if isinstance(receipt, dict) else None
    if type(readers) is not int or readers <= 0 or any(receipt.get(key) != value for key, value in expected.items()):
        raise Blocked("community_prelease_receipt_changed")
    return receipt_sha


def signed_intent_path(journal, plan, export):
    candidates = export["editorial_packet_candidate_sha256"]
    if (set(candidates) != set(plan["batches"]) or not candidates
            or not all(matches(HEX, value) for value in candidates.values())):
        raise Blocked("community_publication_intent_candidates")
    identity = {"parent_authority": plan["staging"]["parent_authority"], "candidates": candidates}
    return journal / PUBLICATION_INTENTS / digest(canonical(identity)), identity


def run_signed_publication(runtime, argv, publish, *, source_sha, bundle_sha256, expected_plan_sha=None):
    """Retain one native release receipt across transient publisher runtimes."""
    export_path = runtime / "community-export.json"
    plan_path = runtime / PLAN
    if not export_path.exists():
        if expected_plan_sha is not None or plan_path.exists():
            raise Blocked("community_prelease_stage_changed")
        return publish()
    export, export_sha = read_settings(export_path)
    if export.get("editorial_handoff_status") != "selected" or "editorial_transfer_receipt_sha256" not in export:
        if expected_plan_sha is not None or (plan_path.exists() and "staging" in read_record(plan_path)[0]):
            raise Blocked("community_prelease_stage_changed")
        return publish()
    plan, plan_sha = read_record(plan_path)
    if expected_plan_sha is not None and plan_sha != expected_plan_sha:
        raise Blocked("community_prelease_stage_changed")
    cdn, cdn_sha = read_settings(runtime / "community-cdn-verified.json")
    check_signed_stage(plan, export, export_sha, cdn, cdn_sha)
    signed_publication_operands(argv, plan)
    journal = Path(plan["journal"]["path"])
    if journal_identity(journal) != plan["journal"]:
        raise Blocked("community_postflight_journal_changed")
    root, identity = signed_intent_path(journal, plan, export)
    requests = root.parent
    requests.mkdir(mode=0o700, exist_ok=True)
    private_path(requests, directory=True)
    root.mkdir(mode=0o700, exist_ok=True)
    private_path(root, directory=True)
    intent = {"schema": PUBLICATION_INTENT_SCHEMA, "identity": identity, "plan": plan}
    lock = os.open(root / "publish.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Blocked("community_publication_intent_busy") from None
        intent_path, receipt_path = root / "intent.json", root / NATIVE_RECEIPT
        if intent_path.exists():
            previous, _ = read_record(intent_path)
            prelease_sha = previous.pop("prelease_sha256", None)
            if previous != intent or (prelease_sha is not None and not matches(HEX, prelease_sha)):
                raise Blocked("community_publication_intent_changed")
            if not receipt_path.exists():
                raise Blocked("community_publication_outcome_unknown")
            receipt, _ = read_record(receipt_path)
        else:
            if receipt_path.exists():
                raise Blocked("community_publication_intent_changed")
            prelease_sha = required_prelease(runtime, plan, plan_sha, export["locale_parent_generation"],
                                             source_sha, bundle_sha256)
            save_atomic(intent_path, {**intent, "prelease_sha256": prelease_sha})
            for directory in (requests, journal, journal.parent):
                sync_directory(directory)
            with contextlib.redirect_stdout(io.StringIO()) as output:
                status = publish(expected_parent_authority_sha256=plan["staging"]["parent_authority"])
            if status != 0:
                return status
            receipt = strict_json(output.getvalue().encode("utf-8"))
            release_identity(receipt, plan)
            save_atomic(receipt_path, receipt)
        release_identity(receipt, plan)
        print(canonical(receipt).decode("utf-8"))
        return 0
    finally:
        os.close(lock)


def read_publication_intent(root):
    intent, _ = read_record(root / "intent.json")
    if intent.get("schema") != PUBLICATION_INTENT_SCHEMA or digest(canonical(intent["identity"])) != root.name:
        raise Blocked("community_publication_intent_changed")
    plan = intent["plan"]
    journal = Path(plan["journal"]["path"])
    if root.parent != journal / PUBLICATION_INTENTS:
        raise Blocked("community_postflight_journal_changed")
    return plan, journal


def publisher_is_running(root):
    lock = private_path(root / "publish.lock")
    before = lock.lstat()
    # A durable intent already exists. Sample the writer without holding the lock
    # across receipt reads or competing with a fresh publication of this intent.
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
    with os.fdopen(os.open(lock, flags), "rb") as handle:
        opened = os.fstat(handle.fileno())
        if ((opened.st_dev, opened.st_ino, opened.st_mode, opened.st_uid)
                != (before.st_dev, before.st_ino, before.st_mode, before.st_uid)):
            raise Blocked("community_publication_intent_lock_changed")
        try:
            fcntl.flock(handle, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def publication_status(journal, intent_sha256):
    """Project one previously prepared operation from its local journal only."""
    if not matches(HEX, intent_sha256):
        raise Blocked("community_publication_intent_identity")
    status = {"schema": STATUS_SCHEMA, "intent_sha256": intent_sha256}
    try:
        binding = journal_identity(journal)
    except FileNotFoundError:
        return {**status, "status": "blocked", "reason": "community_publication_journal_unavailable"}
    journal = Path(binding["path"])
    try:
        intents = private_path(journal / PUBLICATION_INTENTS, directory=True)
        root = private_path(intents / intent_sha256, directory=True)
        plan, _ = read_publication_intent(root)
    except FileNotFoundError:
        # The publisher can create the directory and lock before persisting the intent.
        # A native receipt without its intent is evidence of corruption instead.
        try:
            private_path(journal / PUBLICATION_INTENTS / intent_sha256 / NATIVE_RECEIPT)
        except FileNotFoundError:
            return {**status, "status": "not_submitted"}
        raise Blocked("community_publication_intent_changed") from None
    if (plan["schema"] != SCHEMA or plan["verifier_commit"] not in RECORDED_VERIFIER_COMMITS
            or plan["journal"] != binding):
        raise Blocked("community_postflight_journal_changed")
    try:
        receipt, receipt_sha = read_record(root / NATIVE_RECEIPT)
    except FileNotFoundError:
        if publisher_is_running(root):
            return {**status, "status": "running"}
        # The writer may have committed its receipt and released the lock
        # between the first receipt read and the lock observation.
        try:
            receipt, receipt_sha = read_record(root / NATIVE_RECEIPT)
        except FileNotFoundError:
            return {**status, "status": "blocked", "reason": "community_publication_outcome_unknown"}
    release = release_identity(receipt, plan)
    transition = release["transition_id"]
    status.update(transition_id=transition, native_receipt_sha256=receipt_sha)
    try:
        checkpoint = private_path(journal / transition, directory=True)
        request, request_sha = read_record(checkpoint / "request.json")
    except FileNotFoundError:
        return {**status, "status": "applied"}
    if request != {"plan": plan, "release": release, "native_receipt_sha256": receipt_sha}:
        raise Blocked("community_postflight_checkpoint")
    try:
        proof, proof_sha = read_record(checkpoint / RESULT)
    except FileNotFoundError:
        return {**status, "status": "applied"}
    expected = {"schema": SCHEMA, "status": "verified", "transition_id": transition,
                "cdn_commit": plan["cdn_commit"], "request_sha256": request_sha,
                "native_receipt_sha256": receipt_sha}
    if (any(proof.get(key) != value for key, value in expected.items())
            or set(proof["batches"]) != set(plan["batches"])
            or any(set(batch["readers"]) != set(PUBLIC_ORIGINS) for batch in proof["batches"].values())):
        raise Blocked("community_postflight_result_binding")
    return {**status, "status": "live_verified", "readback_receipt_sha256": proof_sha}


def resume_publication_readback(intent_path, *, expected_release=None):
    root = private_path(editorial_path(intent_path), directory=True)
    plan, journal = read_publication_intent(root)
    if not (root / NATIVE_RECEIPT).exists():
        raise Blocked("community_publication_outcome_unknown")
    receipt, receipt_sha = read_record(root / NATIVE_RECEIPT)
    if expected_release is not None and expected_release != (plan, receipt):
        raise Blocked("community_postflight_native_receipt_changed")
    return confirm_release_readback(journal, plan, receipt, receipt_sha)


def retry_latest_publication(journal):
    """Resume the latest confirmed release using only the durable journal."""
    journal = Path(journal_identity(journal)["path"])
    intents = journal / PUBLICATION_INTENTS
    if not intents.exists():
        return {"status": "no_released_publication", "unknown_outcomes": 0}
    private_path(intents, directory=True)
    latest, latest_fence = None, 0
    conflicting_fence = False
    unknown = 0
    for path in intents.iterdir():
        if not matches(HEX, path.name):
            continue
        private_path(path, directory=True)
        try:
            receipt, _ = read_record(path / NATIVE_RECEIPT)
        except FileNotFoundError:
            unknown += int((path / "intent.json").exists())
            continue
        fence = receipt.get("fence_token") if isinstance(receipt, dict) else None
        if type(fence) is not int or fence <= 0 or receipt.get("status") not in {"released", "already_released"}:
            raise Blocked("community_postflight_native_receipt_invalid")
        if fence > latest_fence:
            latest, latest_fence = path, fence
            conflicting_fence = False
        elif fence == latest_fence:
            conflicting_fence = True
    if conflicting_fence:
        raise Blocked("community_postflight_native_fence_conflict")
    if latest is None:
        return {"status": "no_released_publication", "unknown_outcomes": unknown}
    try:
        report = resume_publication_readback(latest)
    except Blocked as exc:
        if str(exc) != "community_postflight_busy":
            raise
        report = {"status": "verification_in_progress"}
    return {**report, "unknown_outcomes": unknown}


def readback(plan, batch, transition, deadline):
    repo = private_path(Path(batch["repo"]), directory=True)
    selection = batch["selection"]
    with TemporaryDirectory() as temp:
        root = Path(temp)
        exact_repo(repo, REPOSITORY, plan["verifier_commit"])
        exact_repo(repo, REPOSITORY, batch["source_commit"])
        for uid in selection["community_uuids"]:
            nonzero_uuid(uid)
            materialize(repo, batch["source_commit"], f"r-community/posts/{uid}", root)
        for slug in selection["existing_workshop_cover_ids"]:
            if not matches(SLUG, slug):
                raise Blocked("community_postflight_cover_id")
            materialize(repo, batch["source_commit"], f"r-community/workshop-artwork/{slug}", root)
        tools = root / "r-community/tools"
        tools.mkdir(parents=True)
        for name in TOOLS:
            (tools / name).write_bytes(source_file(repo, plan["verifier_commit"], f"r-community/tools/{name}"))
        target = root / "selection.json"
        target.write_bytes(canonical(selection))
        timeout = deadline - time.monotonic()
        if timeout <= 0:
            raise Blocked("community_postflight_deadline")
        report = strict_json(command([sys.executable, "-EsB", str(tools / "verify_testgo.py"), str(target),
                                      "--production-transition", transition,
                                      "--production-cdn-commit", plan["cdn_commit"]], cwd=root, timeout=timeout))
    if (report["schema"] != "webr.r-community.production-readback.v1" or report["transition_id"] != transition
            or report["cdn_commit"] != plan["cdn_commit"] or set(report["readers"]) != set(PUBLIC_ORIGINS)):
        raise Blocked("community_postflight_reader_binding")
    expected = {"verified_community_uuids": selection["community_uuids"],
                "held_uuids": selection["excluded_unverified_community_uuids"],
                "verified_cover_ids": selection["existing_workshop_cover_ids"],
                "verified_article_locales": batch["locale_hashes"]}
    for reader in report["readers"].values():
        if any(reader[key] != value for key, value in expected.items()):
            raise Blocked("community_postflight_public_selection")
    return report


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def save_atomic(path, payload):
    body = canonical(payload)
    if len(body) > MAX_RECORD_BYTES:
        raise Blocked("community_postflight_record_size")
    with TemporaryDirectory(dir=path.parent) as temp:
        candidate = Path(temp) / path.name
        write_owner_only(candidate, body)
        candidate.replace(path)
        sync_directory(path.parent)


def verify_checkpoint(checkpoint, incoming=None):
    root = private_path(editorial_path(checkpoint), directory=True)
    nonzero_uuid(root.name)
    request_path = root / "request.json"
    if incoming is None:
        private_path(request_path)
    lock = os.open(root / "verify.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Blocked("community_postflight_busy") from None
        if incoming is not None and not request_path.exists():
            save_atomic(request_path, incoming)
        checkpoint_data, checksum = read_record(request_path)
        plan, release = checkpoint_data["plan"], checkpoint_data["release"]
        transition = nonzero_uuid(release["transition_id"])
        if root.name != transition or plan["schema"] != SCHEMA or plan["verifier_commit"] not in RECORDED_VERIFIER_COMMITS:
            raise Blocked("community_postflight_checkpoint")
        if incoming is not None and (plan, release) != (incoming["plan"], incoming["release"]):
            raise Blocked("community_postflight_transition_conflict")
        saved = root / RESULT
        if saved.exists():
            report, _ = read_record(saved)
            if report["status"] != "verified" or report["request_sha256"] != checksum:
                raise Blocked("community_postflight_result_binding")
            return report
        deadline = time.monotonic() + READBACK_LIMIT_SECONDS
        batches = {}
        for kind, batch in plan["batches"].items():
            try:
                batches[kind] = readback(plan, batch, transition, deadline)
            except Blocked as exc:
                raise Blocked(f"community_postflight_{kind}_released_readback_pending for {transition}: {exc}") from None
        authorities = {reader["community_authority"] for proof in batches.values() for reader in proof["readers"].values()}
        if len(authorities) != 1:
            raise Blocked("community_postflight_authority_changed")
        report = {"schema": SCHEMA, "status": "verified", "transition_id": transition, "cdn_commit": plan["cdn_commit"],
                  "request_sha256": checksum, "native_receipt_sha256": checkpoint_data["native_receipt_sha256"],
                  "batches": batches}
        save_atomic(saved, report)
        return report
    finally:
        os.close(lock)


def released(runtime, journal):
    export, export_sha = read_settings(runtime / "community-export.json")
    if export.get("editorial_handoff_status") != "selected":
        return {"status": "not_selected"}
    plan, _ = read_record(runtime / PLAN)
    cdn, cdn_sha = read_settings(runtime / "community-cdn-verified.json")
    if (cdn["status"], cdn["generation"], cdn["commit_sha"]) != ("verified", plan["generation"], plan["cdn_commit"]):
        raise Blocked("community_postflight_cdn_receipt_changed")
    if "staging" in plan:
        check_signed_stage(plan, export, export_sha, cdn, cdn_sha)
    receipt, checksum = read_settings(runtime / "community-publish-receipt.json")
    if "staging" in plan:
        if journal_identity(journal) != plan["journal"]:
            raise Blocked("community_postflight_journal_changed")
        intent, _ = signed_intent_path(journal, plan, export)
        return resume_publication_readback(intent, expected_release=(plan, receipt))
    return confirm_release_readback(journal, plan, receipt, checksum)


def confirm_release_readback(journal, plan, receipt, checksum):
    identity = release_identity(receipt, plan)
    if journal_identity(journal) != plan["journal"]:
        raise Blocked("community_postflight_journal_changed")
    root = journal / identity["transition_id"]
    root.mkdir(mode=0o700, exist_ok=True)
    return verify_checkpoint(root, {"plan": plan, "release": identity, "native_receipt_sha256": checksum})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    before = sub.add_parser("prepare")
    before.add_argument("--runtime-dir", type=Path, required=True)
    before.add_argument("--handoff", type=Path, required=True)
    check = sub.add_parser("native-preflight")
    check.add_argument("--runtime-dir", type=Path, required=True)
    check.add_argument("--source-sha", required=True)
    check.add_argument("--runner-temp", type=Path, required=True)
    check.add_argument("--cdn-proof", type=Path, required=True)
    check.add_argument("--client-archive", type=Path, required=True)
    workflow_check = sub.add_parser("bind-workflow-preflight")
    workflow_check.add_argument("--runtime-dir", type=Path, required=True)
    workflow_check.add_argument("--source-sha", required=True)
    workflow_check.add_argument("--cdn-proof", type=Path, required=True)
    after = sub.add_parser("released")
    after.add_argument("--runtime-dir", type=Path, required=True)
    after.add_argument("--journal", type=Path, required=True)
    retry = sub.add_parser("retry")
    retry.add_argument("checkpoint", type=Path)
    retry_publication = sub.add_parser("retry-publication")
    retry_publication.add_argument("intent", type=Path)
    retry_latest = sub.add_parser("retry-latest-publication")
    retry_latest.add_argument("--journal", type=Path, required=True)
    status = sub.add_parser("publication-status")
    status.add_argument("--journal", type=Path, required=True)
    status.add_argument("--intent-sha256", required=True)
    args = parser.parse_args()
    try:
        if args.mode == "prepare":
            result = prepare(private_path(args.runtime_dir, directory=True), args.handoff)
        elif args.mode == "native-preflight":
            result = prelease(private_path(args.runtime_dir, directory=True), args.source_sha, args.runner_temp,
                              args.cdn_proof, args.client_archive)
        elif args.mode == "bind-workflow-preflight":
            result = bind_workflow_prelease(private_path(args.runtime_dir, directory=True), args.source_sha,
                                            args.cdn_proof)
        elif args.mode == "released":
            result = released(private_path(args.runtime_dir, directory=True), args.journal)
        elif args.mode == "retry-publication":
            result = resume_publication_readback(args.intent)
        elif args.mode == "retry-latest-publication":
            result = retry_latest_publication(args.journal)
        elif args.mode == "publication-status":
            result = publication_status(args.journal, args.intent_sha256)
        else:
            result = verify_checkpoint(args.checkpoint)
    except (Blocked, FallbackError) as exc:
        parser.exit(1, f"{exc}\n")
    except (OSError, KeyError, ValueError, RuntimeInputError, TypeError, BadZipFile):
        parser.exit(1, "community_postflight_evidence_invalid\n")
    if result["status"] == "verified":
        result = {**{key: value for key, value in result.items() if key != "batches"},
                  "batches": sorted(result["batches"]), "readers": list(PUBLIC_ORIGINS)}
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
