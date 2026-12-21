"""Run the approved PR 16 transfer under the existing protected publisher."""

import json
import os
from pathlib import Path
import pwd
import socket
import sys
from tempfile import TemporaryDirectory

from build_webr_community_editorial_native import CDN_HTTPS, build_candidate, cdn_remote_git, git
from community_editorial_handoff import SignedEditorialInput, read_handoff
from clickhouse_pressure_gate import ENDPOINT_ENV, load_expected_endpoint_hostname
from materialize_community_publication_runtime import (
    SQL_SHA, RuntimeInputError, install_native_preflight_client, materialize, native_owner_input_bundles,
)
from owned_publication import Blocked, canonical, matches, HEX
from publish_webr_community_editorial_native import apply_prepared
from verify_community_generation_cdn import BASE_RE
from webr_community_publication_fallback import capture_locale_parent, FallbackError


TAG = "refs/tags/webr-pr16-owner-publication-20261222"
WORKFLOW = "statground/Statground_Data_R-project/.github/workflows/webr-pr16-protected-once.yml"
PARENT = "c66553263adc97b08103c801fd7102b29171d2b0f0482378ed9970cc09cc4dee"
TRANSFER = "d76271ca1f290b237f6bb410d56f7445751637866a00a21fa43bfc3247822c88"
HANDOFF = Path("/var/lib/webr-community-editorial-verification/pr16-e405f2980746daf0d748ff42f1dd624a1be864cd244351907a870b45d95b1fa4/editorial-handoff.json")
EXPORT_KEYS = ("R_ECOSYSTEM_CONTENT_KEY", "CLICKHOUSE_HOST", "CLICKHOUSE_PORT", "CLICKHOUSE_USER",
               "CLICKHOUSE_PASSWORD", "CLICKHOUSE_PROTOCOL", "CLICKHOUSE_SECURE", "CLICKHOUSE_HTTP_URL_PATH", ENDPOINT_ENV,
               "CLICKHOUSE_DEFAULT_DATABASE", "WEBR_COMMUNITY_CDN_CH_MAX_EXECUTION_TIME",
               "WEBR_COMMUNITY_CDN_HTTP_TIMEOUT", "WEBR_COMMUNITY_CDN_CH_MAX_THREADS",
               "WEBR_COMMUNITY_CDN_EXPORT_TRANSIENT_FAIL_OPEN")


def check_context():
    expected = {"GITHUB_REPOSITORY": "statground/Statground_Data_R-project", "GITHUB_ACTOR": "statground",
                "GITHUB_EVENT_NAME": "push", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_REF": TAG,
                "GITHUB_WORKFLOW_REF": WORKFLOW + "@" + TAG, "RUNNER_ENVIRONMENT": "self-hosted",
                "RUNNER_NAME": "webr-community-publisher-local"}
    if (any(os.environ.get(key) != value for key, value in expected.items())
            or os.geteuid() != 994 or pwd.getpwuid(994).pw_name != "webr-community-runner"
            or socket.gethostname().split(".", 1)[0].lower() != "server-web"
            or os.environ.get("GITHUB_WORKFLOW_SHA") != os.environ.get("GITHUB_SHA")):
        raise Blocked("community_native_pr16_protected_context")


def main():
    stage = "context"
    try:
        check_context()
        source = os.environ["GITHUB_SHA"]
        archive = Path(os.environ["WEBR_PR16_CLIENT_ARCHIVE"]).resolve(strict=True)
        settings = {key: os.environ.get(key, "") for key in EXPORT_KEYS}
        required = ("R_ECOSYSTEM_CONTENT_KEY", "CLICKHOUSE_HOST", "CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD")
        if (any(not settings[key] for key in required) or not os.environ.get("STATGROUND_CDN2_ADMIN_TOKEN")
                or any(value.strip().strip("\"'") != value or "\n" in value or "\r" in value or "\0" in value
                       for value in settings.values())):
            raise Blocked("community_native_pr16_export_settings")
        if load_expected_endpoint_hostname(settings) != "clickhouse-s1-r1":
            raise Blocked("community_native_pr16_pressure_endpoint")
        with TemporaryDirectory(prefix="webr-pr16-protected-", dir=Path(os.environ["RUNNER_TEMP"]).resolve(strict=True)) as temporary:
            temp = Path(temporary)
            inputs = temp / "parent-inputs"
            stage = "qualified_owner_inputs"
            configs, inventory, tokens, bundle = native_owner_input_bundles(source, SQL_SHA)
            materialize(inputs, temp, configs, inventory, tokens, prelease_runtime_proof=bundle, native_source_sha=source)
            stage = "verified_parent_client"
            client = inputs / "clickhouse-client" / "bin" / "clickhouse-client"
            client.parent.mkdir(mode=0o700, parents=True)
            install_native_preflight_client(archive, client)
            stage = "qualified_parent"
            parent = capture_locale_parent(inputs, Path("statground-sql").resolve(strict=True))
            from export_community_cdn import go_canonical_json_bytes
            from owned_publication import digest
            if digest(go_canonical_json_bytes(parent)) != PARENT:
                raise Blocked("community_native_pr16_parent_changed")
            base = BASE_RE.fullmatch(parent["cdn_base_url"])
            if not base:
                raise Blocked("community_native_pr16_cdn_parent")
            stage = "signed_workshop_cover_scope"
            selectors, provenance = read_handoff(HANDOFF, PARENT)
            selected = selectors.get("covers")
            if (set(selectors) != {"covers"} or not isinstance(selected, SignedEditorialInput)
                    or provenance.get("editorial_transfer_receipt_sha256") != TRANSFER
                    or len(selected.selection["existing_workshop_cover_ids"]) != 26
                    or selected.selection["community_uuids"] or selected.candidate["articles"]):
                raise Blocked("community_native_pr16_cover_scope")
            parent_file = temp / "locale-parent.json"
            parent_file.write_bytes(canonical(parent))
            export_file = temp / "export.env"
            export_file.write_text("".join(f"{key}={value}\n" for key, value in settings.items()), encoding="utf-8")
            stage = "protected_cdn_checkout"
            cdn = temp / "cdn"
            cdn.mkdir(mode=0o700)
            git(cdn, "init", "--quiet")
            git(cdn, "remote", "add", "origin", CDN_HTTPS)
            cdn_remote_git(cdn, "fetch", "--depth=1", "--no-tags", "origin", "refs/heads/main:refs/remotes/origin/main")
            tip = git(cdn, "rev-parse", "refs/remotes/origin/main").decode().strip()
            if tip != base.group(1):
                raise Blocked("community_native_pr16_unpublished_cdn_tip")
            git(cdn, "checkout", "--detach", tip)
            cdn_remote_git(cdn, "push", "--dry-run", "--porcelain", "origin", "HEAD:refs/heads/main")
            stage = "prepare_once"
            prepared = build_candidate(HANDOFF, parent_file, cdn, export_file, archive, source,
                                       runner_temp=temp, expected_transfer_receipt=TRANSFER, cover_only=True)
            print(json.dumps({"stage": stage, "result": prepared}, sort_keys=True), flush=True)
            if prepared.get("status") != "preflight_pass" or not matches(HEX, prepared.get("intent_sha256")):
                return 1
            stage = "apply_once"
            request = HANDOFF.parent / "editorial-candidates" / prepared["intent_sha256"]
            result = apply_prepared(request, temp, archive, source)
            print(json.dumps({"stage": stage, "result": result}, sort_keys=True), flush=True)
            return 0 if result.get("status") == "applied" and not result.get("reason") else 1
    except (Blocked, RuntimeInputError, FallbackError, OSError, ValueError, KeyError, TypeError) as error:
        reason = str(error) if isinstance(error, Blocked) and str(error).startswith("community_") else type(error).__name__
        print(json.dumps({"stage": stage, "status": "blocked", "reason": reason}), flush=True)
        return 1


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())
