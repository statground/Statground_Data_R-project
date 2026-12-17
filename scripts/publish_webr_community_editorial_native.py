"""Check, prepare, or apply a signed Community editorial release on its protected owner."""

import argparse
import contextlib
import fcntl
import io
import json
import os
from pathlib import Path
import stat
import subprocess
from tempfile import TemporaryDirectory

from materialize_community_publication_runtime import (
    ENDPOINTS, MAX_BUNDLE_BYTES, PRELEASE_BUNDLE_FILE, SQL_SHA, RuntimeInputError,
    install_native_preflight_client, invoke_checked_sql_publisher, materialize, native_owner_input_bundles,
    native_runtime_parent, prelease_source_selection, private_owner_bytes, write_owner_only,
)
from community_editorial_handoff import SignedEditorialInput, editorial_path, read_handoff, read_settings
from export_community_cdn import content_secret, derive_key
from owned_publication import Blocked, HEX, canonical, digest, matches, private_path, strict_json
from owned_publication_workers import exact_repo, git, source_file
from qualify_webr_community_locales import COMMIT
from verify_community_editorial_release import (
    PLAN, PRELEASE, check_signed_stage, journal_identity, prelease, prepare, publication_status, read_record,
    required_prelease, resume_publication_readback, run_signed_publication, signed_intent_path,
)
from verify_community_generation_cdn import MAX_PROOF_BYTES, verify as verify_cdn
from webr_community_publication_fallback import (
    FallbackError, has_steady_community_authority, require_live_locale_parent,
)


CDN_REPOSITORY = "statground/web-r_CDN2_community"
PROOF_PATH = "community/ko/generation-proof.json"
INDEXES = ("community/ko/index.json", "community/ko/workshop/index.json")


def qualified_source(source_sha):
    selected = prelease_source_selection(source_sha)
    root = Path(__file__).resolve().parents[1]
    if subprocess.check_output(["git", "--no-optional-locks", "-C", str(root), "status", "--porcelain=v1", "-uno"],
                               timeout=10):
        raise Blocked("community_native_checkout_changed")
    return selected


def signed_handoff(path, authority):
    inputs, provenance = read_handoff(path, authority)
    if (not inputs or any(not isinstance(item, SignedEditorialInput) for item in inputs.values())
            or "editorial_transfer_receipt_sha256" not in provenance):
        raise Blocked("community_native_signed_handoff_required")
    return inputs, provenance


def require_signed_testgo_authority(inputs):
    for editorial in inputs.values():
        editorial.check_test_evidence()
    authorities = {editorial.entry["test_authority"] for editorial in inputs.values()}
    if len(authorities) != 1:
        raise Blocked("community_transfer_testgo_authority_changed")
    authority, = authorities
    try:
        current = has_steady_community_authority("https://testgo.web-r.org", authority)
    except OSError:
        raise Blocked("community_transfer_testgo_authority_unavailable") from None
    if not current:
        raise Blocked("community_transfer_testgo_authority_changed")


def check_editorial_inputs(source_sha, handoff, expected_parent_authority):
    """Reuse sealed TEST evidence for diagnosis. Preparation owns live TEST readback."""
    if not matches(HEX, expected_parent_authority):
        raise Blocked("community_native_public_parent_invalid")
    try:
        selected = qualified_source(source_sha)
    except (OSError, RuntimeInputError, subprocess.SubprocessError):
        raise Blocked("community_native_source_qualification_unavailable") from None
    try:
        native_owner_input_bundles(source_sha, SQL_SHA)
    except (OSError, RuntimeInputError, ValueError):
        raise Blocked("community_native_owner_inputs_unavailable") from None
    try:
        inputs, provenance = signed_handoff(handoff, expected_parent_authority)
    except (OSError, ValueError):
        raise Blocked("community_native_receiver_custody_unavailable") from None

    for editorial in inputs.values():
        editorial.check_test_evidence()

    try:
        require_live_locale_parent(expected_parent_authority)
    except (FallbackError, OSError):
        raise Blocked("community_native_public_parent_unverified") from None

    # A selector change invalidates this snapshot. Preparation still verifies
    # source, trust and actual TEST serving before the first release attempt.
    if read_settings(handoff)[1] != provenance["editorial_handoff_sha256"]:
        raise Blocked("community_native_editorial_inputs_changed")
    return {"status": "owner_inputs_verified", "source_sha": source_sha,
            "qualification_bundle_sha256": selected["bundle_sha256"],
            "parent_authority_sha256": expected_parent_authority,
            "transfer_receipt_sha256": provenance["editorial_transfer_receipt_sha256"],
            "input_types": sorted(inputs), "test_evidence": "signed_selection_reused",
            "live_testgo_readback": "required_at_preparation"}


def check_cdn_checkout(repo, commit):
    if not matches(COMMIT, commit):
        raise Blocked("community_native_cdn_identity")
    exact_repo(repo, CDN_REPOSITORY, commit)
    if (git(repo, "rev-parse", "HEAD").decode().strip() != commit
            or git(repo, "status", "--porcelain=v1", "--", "community")):
        raise Blocked("community_native_cdn_checkout_changed")


def write_stage_bytes(path, body):
    try:
        write_owner_only(path, body)
    except FileExistsError:
        if private_owner_bytes(path, MAX_BUNDLE_BYTES) != body:
            raise Blocked("community_native_stage_record_changed") from None


def prepare_release(runtime, runner_temp, client_archive, source_sha, cdn_root, cdn_commit, handoff,
                    *, verified_export_sha=None):
    runtime = private_path(editorial_path(runtime), directory=True)
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    with os.fdopen(os.open(runtime / "native-prepare.lock", flags, 0o600), "rb") as lock:
        info = os.fstat(lock.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise Blocked("community_native_preparation_lock_custody")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"status": "running", "reason": "community_native_preparation_in_progress"}
        return prepare_in_lock(runtime, runner_temp, client_archive, source_sha, cdn_root, cdn_commit, handoff,
                               verified_export_sha=verified_export_sha)


def prepare_in_lock(runtime, runner_temp, client_archive, source_sha, cdn_root, cdn_commit, handoff,
                    *, verified_export_sha=None):
    selected = qualified_source(source_sha)
    export, export_sha = read_settings(runtime / "community-export.json")
    if verified_export_sha is not None and verified_export_sha != export_sha:
        raise Blocked("community_prelease_stage_changed")
    staged_parent = export["locale_parent_authority"]
    inputs, provenance = signed_handoff(handoff, staged_parent)
    if provenance != {key: export[key] for key in provenance}:
        raise Blocked("community_native_signed_handoff_required")
    cdn_root = private_path(editorial_path(cdn_root), directory=True)
    check_cdn_checkout(cdn_root, cdn_commit)
    proof = source_file(cdn_root, cdn_commit, PROOF_PATH)
    if not 0 < len(proof) <= MAX_PROOF_BYTES:
        raise Blocked("community_native_cdn_proof_invalid")
    raw = strict_json(proof)
    if (raw["generation"] != export["generation"] or raw["complete"] is not True
            or export["generation_complete"] is not True or raw["item_count"] != export["generation_item_count"]
            or raw["identity_hash"] != export["generation_identity_hash"]
            or raw["content_hash"] != export["generation_content_hash"]):
        raise Blocked("community_native_cdn_proof_changed")

    proof_path = runtime / "generation-proof.json"
    cdn_receipt_path = runtime / "community-cdn-verified.json"
    if (runtime / PRELEASE).exists():
        plan, plan_sha = read_record(runtime / PLAN)
        receipt, receipt_sha = read_record(cdn_receipt_path)
        check_signed_stage(plan, export, export_sha, receipt, receipt_sha)
        if (plan["cdn_commit"] != cdn_commit or plan["staging"]["proof_sha256"] != digest(proof)
                or private_owner_bytes(proof_path, MAX_PROOF_BYTES) != proof):
            raise Blocked("community_native_cdn_proof_changed")
        required_prelease(runtime, plan, plan_sha, export["locale_parent_generation"], source_sha,
                          selected["bundle_sha256"])
        journal = Path(plan["journal"]["path"])
        intent, _ = signed_intent_path(journal, plan, export)
        status = publication_status(journal, intent.name)
        if status["status"] != "not_submitted":
            return status
        require_live_locale_parent(staged_parent)
        return read_record(runtime / PRELEASE)[0]

    # Check the current owner, the signed TEST generation, and the public parent
    # before the existing bounded immutable-CDN verification.
    native_owner_input_bundles(source_sha, SQL_SHA)
    require_live_locale_parent(staged_parent)
    if verified_export_sha is None:
        for editorial in inputs.values():
            editorial.verify_testgo()
    else:
        # The native exporter checked each selected TEST artifact. The exact
        # export receipt and signed handoff above bind those results to this stage.
        require_signed_testgo_authority(inputs)
    try:
        key = derive_key(content_secret(dict(os.environ)))
    except SystemExit:
        raise Blocked("community_native_content_key_unavailable") from None
    receipt = verify_cdn(f"https://cdn.jsdelivr.net/gh/{CDN_REPOSITORY}@{cdn_commit}", cdn_root / PROOF_PATH,
                         [(path, cdn_root / path) for path in INDEXES], 8, 5.0,
                         workshop_root=cdn_root, workshop_key=key)
    check_cdn_checkout(cdn_root, cdn_commit)
    if (receipt.get("status") != "verified" or receipt.get("commit_sha") != cdn_commit
            or receipt.get("generation") != export["generation"] or receipt.get("proof_sha256") != digest(proof)
            or receipt.get("item_count") != raw["item_count"] or receipt.get("workshop_complete") is not True
            or ("locales" in inputs and receipt.get("locale_complete") is not True)):
        raise Blocked("community_native_cdn_receipt_invalid")
    if read_settings(runtime / "community-export.json")[1] != export_sha:
        raise Blocked("community_prelease_stage_changed")
    write_stage_bytes(proof_path, proof)
    write_stage_bytes(cdn_receipt_path, canonical(receipt))
    prepare(runtime, handoff, expected_export_sha=export_sha)
    return prelease(runtime, source_sha, runner_temp, proof_path, client_archive)


def finish_readback(journal, intent):
    status = publication_status(journal, intent.name)
    if status["status"] != "applied":
        return status
    try:
        resume_publication_readback(intent)
    except Blocked as exc:
        reason = str(exc)
        if reason == "community_postflight_busy" or (
                reason.startswith("community_postflight_") and "_released_readback_pending" in reason):
            return {**status, "reason": "community_publication_readback_pending"}
        raise
    return publication_status(journal, intent.name)


def apply_prepared(runtime, runner_temp, client_archive, source_sha):
    runtime = private_path(editorial_path(runtime), directory=True)
    plan, plan_sha = read_record(runtime / PLAN)
    export, export_sha = read_settings(runtime / "community-export.json")
    cdn, cdn_sha = read_settings(runtime / "community-cdn-verified.json")
    binding = check_signed_stage(plan, export, export_sha, cdn, cdn_sha)
    journal = Path(plan["journal"]["path"])
    if journal_identity(journal) != plan["journal"]:
        raise Blocked("community_postflight_journal_changed")
    intent, _ = signed_intent_path(journal, plan, export)
    status = publication_status(journal, intent.name)
    if status["status"] != "not_submitted":
        return finish_readback(journal, intent) if status["status"] == "applied" else status

    selected = qualified_source(source_sha)
    required_prelease(runtime, plan, plan_sha, export["locale_parent_generation"], source_sha, selected["bundle_sha256"])
    proof = private_owner_bytes(runtime / "generation-proof.json", MAX_BUNDLE_BYTES)
    if digest(proof) != binding["proof_sha256"]:
        raise Blocked("community_prelease_proof_changed")
    configs, inventory, tokens, bundle = native_owner_input_bundles(source_sha, SQL_SHA)
    with TemporaryDirectory(prefix="community-native-publish-", dir=native_runtime_parent(runner_temp)) as scratch:
        scratch = Path(scratch)
        inputs = scratch / "inputs"
        materialize(inputs, scratch, configs, inventory, tokens, prelease_runtime_proof=bundle,
                    native_source_sha=source_sha)
        proof_path = inputs / "generation-proof.json"
        client = inputs / "clickhouse-client"
        write_owner_only(proof_path, proof)
        install_native_preflight_client(client_archive, client)
        argv = ["publish", "--generation", plan["generation"], "--cdn-proof", str(proof_path),
                "--cdn-base-url", f"https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@{plan['cdn_commit']}",
                "--reader-inventory", str(inputs / "reader-inventory.json"), "--reader-timeout-seconds", "90",
                "--clickhouse-client", str(client)]
        for name in ENDPOINTS:
            argv.extend(("--endpoint", f"{name}={inputs / 'endpoints' / (name + '.xml')}"))
        require_live_locale_parent(binding["parent_authority"])

        def publish(*, expected_parent_authority_sha256):
            return invoke_checked_sql_publisher(
                [*argv, "--prelease-runtime-proof-bundle", str(inputs / PRELEASE_BUNDLE_FILE)],
                recheck=lambda: prelease_source_selection(source_sha) == selected,
                prelease_selection=selected, expected_parent_authority_sha256=expected_parent_authority_sha256,
            )

        with contextlib.redirect_stdout(io.StringIO()):
            result = run_signed_publication(runtime, argv, publish, source_sha=source_sha,
                                            bundle_sha256=selected["bundle_sha256"], expected_plan_sha=plan_sha)
    if result != 0:
        return publication_status(journal, intent.name)
    return finish_readback(journal, intent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--check-inputs", action="store_true",
                       help="read the sealed inputs, receiver trust, TEST selection and current public parent")
    modes.add_argument("--prepare", action="store_true")
    modes.add_argument("--apply", action="store_true")
    parser.add_argument("--runtime-dir", type=Path)
    parser.add_argument("--runner-temp", type=Path)
    parser.add_argument("--client-archive", type=Path)
    parser.add_argument("--source-sha", required=True)
    parser.add_argument("--cdn-root", type=Path)
    parser.add_argument("--cdn-commit")
    parser.add_argument("--handoff", type=Path)
    parser.add_argument("--expected-parent-authority", help="reviewed Community parent for --check-inputs")
    args = parser.parse_args()
    runtime_args = (args.runtime_dir, args.runner_temp, args.client_archive)
    prepare_args = (args.cdn_root, args.cdn_commit, args.handoff)
    if args.check_inputs:
        if not args.handoff or not args.expected_parent_authority or any((*runtime_args, *prepare_args[:2])):
            parser.error("--check-inputs requires --handoff and --expected-parent-authority without staging arguments")
    elif not all(runtime_args) or args.expected_parent_authority:
        parser.error("--prepare and --apply require --runtime-dir, --runner-temp and --client-archive")
    if args.prepare and not all(prepare_args):
        parser.error("--prepare requires --cdn-root, --cdn-commit and --handoff")
    if args.apply and any(prepare_args):
        parser.error("CDN checkout and handoff arguments are for --prepare")
    common_args = (*runtime_args, args.source_sha)
    try:
        if args.check_inputs:
            result = check_editorial_inputs(args.source_sha, args.handoff, args.expected_parent_authority)
        elif args.prepare:
            result = prepare_release(*common_args, *prepare_args)
        else:
            result = apply_prepared(*common_args)
        if args.prepare and result["status"] == "preflight_pass":
            result = {key: result[key] for key in ("status", "source_sha", "generation", "cdn_commit", "cdn_proof_sha256")}
    except Blocked as exc:
        reason = str(exc)
        if not reason.isascii() or not reason.startswith("community_") or not reason.replace("_", "").isalnum():
            reason = "community_native_publication_refused"
        result = {"status": "blocked", "reason": reason}
    except (FallbackError, RuntimeInputError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        result = {"status": "blocked", "reason": "community_native_publication_inputs_unavailable"}
    print(json.dumps(result, sort_keys=True))
    return 1 if result["status"] == "blocked" else 0


if __name__ == "__main__":
    raise SystemExit(main())
