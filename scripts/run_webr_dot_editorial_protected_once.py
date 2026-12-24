"""Run the approved Dot editorial transfer under the existing protected publisher."""

import json
import os
from pathlib import Path
import pwd
import socket
import sys
from tempfile import TemporaryDirectory

from build_webr_community_editorial_native import CDN_HTTPS, build_candidate, cdn_remote_git, git, upload_candidate
from community_editorial_handoff import SignedEditorialInput, read_handoff
from clickhouse_pressure_gate import ENDPOINT_ENV, load_expected_endpoint_hostname
from materialize_community_publication_runtime import (
    SQL_SHA, RuntimeInputError, install_native_preflight_client, materialize, native_owner_input_bundles,
)
from owned_publication import Blocked, canonical, matches, HEX
from publish_webr_community_editorial_native import apply_prepared, prepare_release
from verify_community_generation_cdn import BASE_RE
from workshop_edition_readback import require_public_workshop_readers
from webr_community_publication_fallback import capture_locale_parent, FallbackError


TAG = "refs/tags/webr-dot-six-community-locales-20261225-preserved-retry"
WORKFLOW = "statground/Statground_Data_R-project/.github/workflows/webr-dot-editorial-protected-once.yml"
PARENT = '3574d32e56a98542a8e7b7cdc8c317fe362d00612584c4f4dd5bf70633bb732e'
TRANSFER = '171d32bd729e94d28da14d0b742227ca08db4b3e0260c9b834369ae4dc926951'
HANDOFF = Path("/var/lib/webr-community-editorial-verification/dot-six-held-retry-20261225-61ae1563d894e3480409f52c87aa11c2acac3a9c8e24d23b5d3fb263286db895/editorial-handoff.json")
APPROVED_PREPARED_LOAD = {'digests': {'candidate-cdn-projection.json': '3a363a0e73bc5ee6f2e1aec4a87866542dbbeeca276f08f184d7815d646b66d1',
             'candidate-public-rows.jsonl': 'd0e5832eceaceb5566bedb61ba959e6341e605464c9f19ba9b7d7810d1cff031',
             'generation-intent.json': '78c90515a4289d3f2906d8f6e60271c91f48291b02d5b4578eac274a839805f7',
             'loader-receipt.json': '87315ef6831ee8dee4ce03e7f8bd35bd38304ef0ed86a36826774113f4379e25',
             'locale-parent.json': '3574d32e56a98542a8e7b7cdc8c317fe362d00612584c4f4dd5bf70633bb732e'},
 'generation': '2026-12-24 16:57:28.889716',
 'runtime': '55dcf0be29b6ec78c08abd61a4dc497036751ea5ab486a16758df8d69fac2add',
 'source': 'f886d9726f2a6a7a5ac76638da8d6710c5c840ec'}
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
        raise Blocked("community_native_dot_editorial_protected_context")


def main():
    stage = "context"
    try:
        check_context()
        source = os.environ["GITHUB_SHA"]
        archive = Path(os.environ["WEBR_DOT_EDITORIAL_CLIENT_ARCHIVE"]).resolve(strict=True)
        settings = {key: os.environ.get(key, "") for key in EXPORT_KEYS}
        required = ("R_ECOSYSTEM_CONTENT_KEY", "CLICKHOUSE_HOST", "CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD")
        if (any(not settings[key] for key in required) or not os.environ.get("STATGROUND_CDN2_ADMIN_TOKEN")
                or any(value.strip().strip("\"'") != value or "\n" in value or "\r" in value or "\0" in value
                       for value in settings.values())):
            raise Blocked("community_native_dot_editorial_export_settings")
        if load_expected_endpoint_hostname(settings) != "clickhouse-s1-r1":
            raise Blocked("community_native_dot_editorial_pressure_endpoint")
        with TemporaryDirectory(prefix="webr-six-community-protected-", dir=Path(os.environ["RUNNER_TEMP"]).resolve(strict=True)) as temporary:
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
                raise Blocked("community_native_dot_editorial_parent_changed")
            base = BASE_RE.fullmatch(parent["cdn_base_url"])
            if not base:
                raise Blocked("community_native_dot_editorial_cdn_parent")
            require_public_workshop_readers(PARENT)
            stage = "signed_editorial_scope"
            selectors, provenance = read_handoff(HANDOFF, PARENT)
            counts = {"locales": ("articles", 6)}
            if (set(selectors) != set(counts) or provenance.get("editorial_transfer_receipt_sha256") != TRANSFER
                    or any(not isinstance(selectors[kind], SignedEditorialInput)
                           or len(selectors[kind].candidate[field]) != count
                           for kind, (field, count) in counts.items())):
                raise Blocked("community_native_dot_editorial_scope")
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
            if tip != '58ec720b1e2f012577762f2a324872982641fce3':
                raise Blocked("community_native_dot_editorial_cdn_tip_changed")
            if tip != base.group(1):
                cdn_remote_git(cdn, "fetch", "--depth=1", "--no-tags", "origin", base.group(1))
            git(cdn, "checkout", "--detach", tip)
            cdn_remote_git(cdn, "push", "--dry-run", "--porcelain", "origin", "HEAD:refs/heads/main")
            stage = "build_once"
            candidate = build_candidate(HANDOFF, parent_file, cdn, export_file, archive, source,
                                        checkout_parent=tip, approved_load=APPROVED_PREPARED_LOAD)
            print(json.dumps({"stage": stage, "result": candidate}, sort_keys=True), flush=True)
            if candidate.get("status") != "candidate_committed_locally" or not matches(HEX, candidate.get("intent_sha256")):
                return 1
            request = HANDOFF.parent / "editorial-candidates" / candidate["intent_sha256"]
            stage = "preserved_catalog"
            report = json.loads((request / "community-export.json").read_bytes())
            expected = {
                "generation_item_count": 1743,
                "locale_count": 23,
                "locale_article_count": 15,
                "locale_retained_article_count": 9,
                "locale_changed_article_count": 0,
                "locale_removed_article_count": 0,
                "workshop_item_count": 42,
                "workshop_cover_asset_count": 42,
                "workshop_content_hash": 'dd99952fe68975cf7a082fa5543f8c8a0f93116332600a26b6f997d927aaede4',
                "workshop_edition_retained_count": 5,
                "workshop_edition_changed_count": 0,
                "workshop_edition_removed_count": 0,
                "notebook_display_items": 11,
                "notebook_display_locales": 23,
            }
            if any(report.get(field) != value for field, value in expected.items()):
                print(json.dumps({"stage": stage, "observed": {field: report.get(field) for field in expected}}),
                      flush=True)
                raise Blocked("community_native_dot_editorial_catalog_preservation")
            stage = "publish_cdn_candidate"
            uploaded = upload_candidate(request, cdn, {"cdn_parent_commit": tip, "source_sha": source, "parent_authority": PARENT}, candidate)
            stage = "prepare_once"
            prepared = prepare_release(request, temp, archive, source, cdn, uploaded["remote_sha"], HANDOFF)
            print(json.dumps({"stage": stage, "status": prepared.get("status")}, sort_keys=True), flush=True)
            if prepared.get("status") != "preflight_pass":
                return 1
            stage = "apply_once"
            result = apply_prepared(request, temp, archive, source)
            print(json.dumps({"stage": stage, "result": result}, sort_keys=True), flush=True)
            return 0 if result.get("status") == "verified" else 1
    except (Blocked, RuntimeInputError, FallbackError, OSError, ValueError, KeyError, TypeError) as error:
        reason = str(error) if isinstance(error, Blocked) and str(error).startswith("community_") else type(error).__name__
        print(json.dumps({"stage": stage, "status": "blocked", "reason": reason}), flush=True)
        return 1


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())
