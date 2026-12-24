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


TAG = "refs/tags/webr-dot-editorial-owner-cover-parity-20261225-once"
WORKFLOW = "statground/Statground_Data_R-project/.github/workflows/webr-dot-editorial-protected-once.yml"
PARENT = "5da6e95ba039019561763cb316ce646b1d3bb1174cda386b3dd75054d3720321"
TRANSFER = "64578df29de5a8377533f3653ba29419fe9b2dd1448f1dcfcff3bad17571cc89"
HANDOFF = Path("/var/lib/webr-community-editorial-verification/dot-20261225-b7b8bdb535eec77399b02f5fe5423dc37322b722503ba1cfe6c309786cee9ff2/editorial-handoff.json")
APPROVED_PREPARED_LOAD = {'digests': {'candidate-cdn-projection.json': 'dbd47db66329aa49fdd43cf36165700050b8ccdba71e38dd5d0244af5d471c51',
             'candidate-public-rows.jsonl': 'd0e5832eceaceb5566bedb61ba959e6341e605464c9f19ba9b7d7810d1cff031',
             'generation-intent.json': '0beb989e110728ad44f9c23d7c2f2f9f7810a587bf214b762fbd820220e17ba9',
             'loader-receipt.json': '4e665aec92d1c8933371439a6f948c59b45381b2969269277de7d91c1536d06d',
             'locale-parent.json': '5da6e95ba039019561763cb316ce646b1d3bb1174cda386b3dd75054d3720321'},
 'generation': '2026-12-24 15:21:22.225051',
 'runtime': '618e0d7f30175a63949b7fae89dd45597030ca7d5c85f71148236591a54ed2f9',
 'source': 'b894cc3eb5a011c64856f96e31de144a5e19c096'}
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
                raise Blocked("community_native_dot_editorial_parent_changed")
            base = BASE_RE.fullmatch(parent["cdn_base_url"])
            if not base:
                raise Blocked("community_native_dot_editorial_cdn_parent")
            require_public_workshop_readers(PARENT)
            stage = "signed_editorial_scope"
            selectors, provenance = read_handoff(HANDOFF, PARENT)
            counts = {"locales": ("articles", 7), "covers": ("covers", 2), "workshop-editions": ("workshop_editions", 4)}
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
