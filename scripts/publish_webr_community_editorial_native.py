"""Apply one prepared and preflight-verified Community editorial release on its protected owner."""

import argparse
import contextlib
import io
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from materialize_community_publication_runtime import (
    ENDPOINTS, MAX_BUNDLE_BYTES, PRELEASE_BUNDLE_FILE, SQL_SHA, RuntimeInputError,
    install_native_preflight_client, invoke_checked_sql_publisher, materialize, native_owner_input_bundles,
    native_runtime_parent, prelease_source_selection, private_owner_bytes, write_owner_only,
)
from owned_publication import Blocked, digest, private_path
from community_editorial_handoff import editorial_path, read_settings
from verify_community_editorial_release import (
    PLAN, check_signed_stage, journal_identity, publication_status, read_record, required_prelease,
    resume_publication_readback, run_signed_publication, signed_intent_path,
)
from webr_community_publication_fallback import FallbackError, require_live_locale_parent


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

    selected = prelease_source_selection(source_sha)
    source_root = Path(__file__).resolve().parents[1]
    if subprocess.check_output(["git", "-C", str(source_root), "status", "--porcelain=v1", "-uno"], timeout=10):
        raise Blocked("community_native_checkout_changed")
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
    parser.add_argument("--apply", required=True, action="store_true")
    parser.add_argument("--runtime-dir", required=True, type=Path)
    parser.add_argument("--runner-temp", required=True, type=Path)
    parser.add_argument("--client-archive", required=True, type=Path)
    parser.add_argument("--source-sha", required=True)
    args = parser.parse_args()
    try:
        result = apply_prepared(args.runtime_dir, args.runner_temp, args.client_archive, args.source_sha)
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
