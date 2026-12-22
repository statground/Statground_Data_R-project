#!/usr/bin/env python3
"""Request or admit one supplemental publication after an overdue Web-R release."""

from __future__ import annotations

import argparse
import ast
import datetime as dt
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import urllib.request
from zoneinfo import ZoneInfo

from materialize_community_publication_runtime import (
    PRELEASE_BUNDLE_FILE, RuntimeInputError, prelease_source_selection, public_owner_bytes, validate_prelease_bundle,
)
from publish_webr_community_editorial import EDITORIAL_PARENT, EDITORIAL_TAG


REPOSITORY = "statground/Statground_Data_R-project"
GIT_ORIGIN = f"git@github.com:{REPOSITORY}.git"
PUBLISHER_ACTOR = "statground"
MAIN = "refs/heads/main"
TAG_PREFIX = "refs/tags/webr-community-publish-fallback-"
NOTEBOOK_RECOVERY_TAG = "refs/tags/webr-community-publish-notebook-20261213-cdn-recovery-once"
NOTEBOOK_RECOVERY_DATE = dt.date(2026, 12, 13)
NOTEBOOK_RECOVERY_PARENT = "a45480e6a0da30dd0e05ebeb59bb45672bb1803d892202aed9ba3a37e8d829df"
NOTEBOOK_RECOVERY_WITHDRAWN = "43cf2794-d996-44e4-a2ca-02f25f03e240"
NOTEBOOK_RECOVERY_VISIBLE = {
    "98636b4b-7f39-5aeb-ad67-2ce2272e2e55": (
        "cf6e558bde4fdecf4b84fc405957abff1d177138",
        "aa190a9b80c204aab0abef4daede43596e0516715e87a4b3cd9ed93981c33fab",
    ),
    "6b194d99-9103-5a6a-a602-9d7da09f77ef": (
        "5902df743876d48e6fdafe11273b5765a0f726c5",
        "8c9cc9814c8da0d92199265e1accc4923176fc76ac1d6fbe8d17ec46b3850db5",
    ),
}
WORKSHOP_EDITION_TAG = "refs/tags/webr-community-publish-user2004-editions-c351105-canonical-checkout-20261222-once"
WORKSHOP_EDITION_PARENT = "c351105352e3c419e28f0d21babbb017f498cc89f2ec4807a9c88d0ff1828bf4"
KST = ZoneInfo("Asia/Seoul")
MAX_RELEASE_AGE = dt.timedelta(hours=24)
# The public preview exposes the candidate creation time. The existing publisher
# job is limited to 45 minutes, and the protected check uses the real release time.
PUBLIC_CLOCK_MARGIN = dt.timedelta(minutes=45)
SHA = re.compile(r"[0-9a-f]{40}")
GENERATION = re.compile(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{6})(?::\d{1,20}){3}")
SELECTOR = "scripts/webr_community_prelease_selection.py"


class FallbackError(RuntimeError):
    pass


class ReaderQualificationError(FallbackError):
    """Expose only the fixed diagnostic for an early reader check."""


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        cwd=repo,
        check=True, capture_output=True, text=True, timeout=30,
    ).stdout


def remote_refs(repo: Path, *wanted: str) -> dict[str, str]:
    result = {}
    for line in git(repo, "ls-remote", "--refs", "origin", *wanted).splitlines():
        digest, ref = line.split("\t")
        if not SHA.fullmatch(digest) or ref not in wanted or ref in result:
            raise FallbackError("unexpected Git remote ref")
        result[ref] = digest
    return result


def daily_tag(now: dt.datetime) -> str:
    return TAG_PREFIX + now.astimezone(KST).date().isoformat()


def public_generation() -> dt.datetime:
    markers = set()
    for section in ("rcommunity", "community"):
        url = f"https://www.web-r.org/homepage/content-summary/?section={section}&lang=ko"
        request = urllib.request.Request(url, headers={"Accept": "application/json", "Cache-Control": "no-cache"})
        with urllib.request.urlopen(request, timeout=12) as response:
            if response.status != 200 or response.geturl() != url:
                raise FallbackError("unexpected public preview response")
            raw = response.read(65537)
        if len(raw) > 65536:
            raise FallbackError("public preview is too large")
        preview = json.loads(raw)
        if preview.get("ok") is not True or preview.get("section") != section:
            raise FallbackError("public preview is unavailable")
        marker = str(preview.get("community_generation", ""))
        if preview.get("closed") is True or not GENERATION.fullmatch(marker):
            raise FallbackError("public preview is missing a serving generation")
        markers.add(marker)
    if len(markers) != 1:
        raise FallbackError("public cards report different generations")
    match = GENERATION.fullmatch(markers.pop())
    return dt.datetime.fromisoformat(match[1]).replace(tzinfo=dt.timezone.utc)


def qualified_source_ready(repo: Path, head: str) -> bool:
    """Keep the daily tag available until main passes the source lineage gate."""
    try:
        body = git(repo, "show", f"{head}:{SELECTOR}")
        if len(body.encode()) > 65536:
            return False
        nodes = ast.parse(body).body
        if (nodes and isinstance(nodes[0], ast.Expr) and isinstance(nodes[0].value, ast.Constant)
                and isinstance(nodes[0].value.value, str)):
            nodes = nodes[1:]
        if len(nodes) != 1:
            return False
        assignment = nodes[0]
        if (not isinstance(assignment, ast.Assign)
                or len(assignment.targets) != 1 or not isinstance(assignment.targets[0], ast.Name)
                or assignment.targets[0].id != "PRELEASE_RUNTIME_SOURCE_SELECTION"):
            return False
        selected = ast.literal_eval(assignment.value)
        ancestor = selected["source_binding"]["data_source_sha"]
        if not isinstance(ancestor, str) or not SHA.fullmatch(ancestor) or ancestor == head:
            return False
        git(repo, "merge-base", "--is-ancestor", ancestor, head)
        return git(repo, "diff", "--name-only", ancestor, head).splitlines() == [SELECTOR]
    except (KeyError, SyntaxError, TypeError, ValueError, subprocess.CalledProcessError):
        return False


def request_fallback(repo: Path, now: dt.datetime, *, apply: bool) -> dict:
    if git(repo, "remote", "get-url", "origin").strip() != GIT_ORIGIN:
        raise FallbackError("supplemental publisher Git origin differs")
    tag = daily_tag(now)
    refs = remote_refs(repo, MAIN, tag)
    head = refs.get(MAIN)
    if not head:
        raise FallbackError("default branch is unavailable")
    if tag in refs:
        return {"status": "already_requested_today", "tag": tag}
    created = public_generation()
    if now - created < MAX_RELEASE_AGE + PUBLIC_CLOCK_MARGIN:
        return {"status": "recent_publication", "generation_created_at": created.isoformat(), "tag": tag}
    if not apply:
        return {"status": "would_request", "tag": tag, "head": head}
    git(repo, "fetch", "--quiet", "--no-tags", "origin", MAIN)
    if git(repo, "rev-parse", "FETCH_HEAD").strip() != head:
        raise FallbackError("default branch changed during fallback request")
    if not qualified_source_ready(repo, head):
        return {"status": "waiting_for_qualified_source", "tag": tag, "head": head}
    git(repo, "push", "--quiet", "origin", f"{head}:{tag}")
    if remote_refs(repo, tag).get(tag) != head:
        raise FallbackError("supplemental publication tag did not verify")
    return {"status": "requested", "tag": tag, "head": head}


def verify_workflow_identity(repo: Path, env: dict[str, str]) -> str:
    event, ref, head = (env.get(key, "") for key in ("GITHUB_EVENT_NAME", "GITHUB_REF", "GITHUB_SHA"))
    if env.get("GITHUB_REPOSITORY") != REPOSITORY or env.get("GITHUB_RUN_ATTEMPT") != "1":
        raise FallbackError("publication workflow context differs")
    if event == "schedule" and ref == MAIN:
        return "scheduled"
    recovery = ref == NOTEBOOK_RECOVERY_TAG
    editorial = ref in (EDITORIAL_TAG, WORKSHOP_EDITION_TAG)
    if (event != "push" or env.get("GITHUB_ACTOR") != PUBLISHER_ACTOR or
            not (recovery or editorial or re.fullmatch(re.escape(TAG_PREFIX) + r"\d{4}-\d{2}-\d{2}", ref))
            or not SHA.fullmatch(head)):
        raise FallbackError("supplemental publication identity differs")
    if git(repo, "rev-parse", "HEAD").strip() != head or remote_refs(repo, MAIN, ref) != {MAIN: head, ref: head}:
        raise FallbackError("supplemental tag must match the current default branch")
    if editorial:
        return "approved_editorial"
    return "notebook_recovery" if recovery else "fallback"


def qualify_notebook_recovery(publisher, native, current, now: dt.datetime) -> dict:
    if now.astimezone(KST).date() != NOTEBOOK_RECOVERY_DATE:
        return {"status": "expired_notebook_recovery", "publish": False}
    if native.canonical_json_hash(current.authority()) != NOTEBOOK_RECOVERY_PARENT:
        return {"status": "notebook_recovery_parent_changed", "publish": False}
    visible = sorted(NOTEBOOK_RECOVERY_VISIBLE)
    rows = publisher.all_queries(
        """
        SELECT toString(n.uuid_share) AS share_id,
               JSONExtractString(ifNull(n.created_log, ''), 'action') AS source_action,
               JSONExtractString(ifNull(n.created_log, ''), 'source_commit') AS source_commit,
               JSONExtractString(ifNull(n.created_log, ''), 'document_sha256') AS document_sha256
          FROM webr_webr.v_d1_notebook AS n
         WHERE n.share = 1 AND n.uuid_share IN ({first:UUID}, {second:UUID}, {removed:UUID})
         ORDER BY share_id LIMIT 4
        """,
        {"first": visible[0], "second": visible[1], "removed": NOTEBOOK_RECOVERY_WITHDRAWN},
    )
    expected = [
        {"share_id": identity, "source_action": "publish_webr_editorial_notebook",
         "source_commit": NOTEBOOK_RECOVERY_VISIBLE[identity][0],
         "document_sha256": NOTEBOOK_RECOVERY_VISIBLE[identity][1]}
        for identity in visible
    ]
    if set(rows) != set(native.ENDPOINT_NAMES) or any(actual != expected for actual in rows.values()):
        raise FallbackError("the approved Notebook source state differs")
    return {"status": "approved_notebook_recovery", "publish": True}


def native_publisher(runtime: Path, sql: Path):
    # The workflow has already verified the immutable Statground SQL checkout and
    # materialized the existing owner-only credentials for these four endpoints.
    sys.path.insert(0, str(sql / "docker-compose" / "50005_Clickhouse_Statground"))
    import webr_community_generation_publisher as native

    endpoints = [native.Endpoint(name, runtime / "endpoints" / f"{name}.xml") for name in native.ENDPOINT_NAMES]
    client = native.Client(runtime / "clickhouse-client" / "bin" / "clickhouse-client", endpoints)
    return native, native.Publisher(client, endpoints)


def require_qualified_reader_epochs(runtime: Path, sql: Path) -> None:
    """Check the active reader epochs before the job loads or exports a candidate."""
    native, publisher = native_publisher(runtime, sql)
    try:
        selection = prelease_source_selection()
        inventory = native.parse_reader_inventory(runtime / "reader-inventory.json")
        bundle = validate_prelease_bundle(public_owner_bytes(runtime / PRELEASE_BUNDLE_FILE), {
            "schema": native.READER_CONFIG_SCHEMA,
            "reader_inventory_revision": inventory.revision,
            "readers": [{"app_service": reader.app_service, "instance_id": reader.instance_id,
                         "inventory_endpoint": reader.inventory_endpoint} for reader in inventory.readers],
        }, selection)
    except (RuntimeInputError, native.PublishError, OSError, ValueError, KeyError) as error:
        raise ReaderQualificationError("qualified_reader_input_unavailable") from error
    try:
        states = publisher.discover_readers(inventory)
    except native.PublishError as error:
        raise ReaderQualificationError("qualified_reader_readback_unavailable") from error
    qualified = {identity: reader["reader_epoch_uuid"] for identity, reader in bundle["readers"].items()}
    observed = {state.reader.instance_id: state.reader_epoch_uuid for state in states}
    if len(observed) != len(states) or observed != qualified:
        raise ReaderQualificationError("qualified_reader_epoch_changed")


def capture_locale_parent(runtime: Path, sql: Path) -> dict:
    native, publisher = native_publisher(runtime, sql)
    try:
        authority = publisher.latest_state().authority()
    except native.PublishError:
        raise FallbackError("the publisher could not verify the active Community locale parent") from None
    require_live_locale_parent(native.canonical_json_hash(authority))
    return authority


def require_live_locale_parent(token: str) -> None:
    from qualify_webr_community_locales import PUBLIC_ORIGINS

    for origin in PUBLIC_ORIGINS:
        url = origin + "/community/ajax_list/?page=1&lang=ko"
        request = urllib.request.Request(url, headers={"Accept": "application/json", "Cache-Control": "no-cache"})
        with urllib.request.urlopen(request, timeout=8) as response:
            if (response.status != 200 or response.geturl() != url
                    or response.headers.get("X-WebR-Publication-Phase-Community") != "steady"
                    or response.headers.get("X-WebR-Publication-Authority-Community") != token):
                raise FallbackError("the active Community locale parent differs across public hosts")


def check_release_age(runtime: Path, sql: Path, ref: str) -> dict:
    native, publisher = native_publisher(runtime, sql)
    try:
        current = publisher.latest_state()
        now = publisher.database_now()
        if ref == NOTEBOOK_RECOVERY_TAG:
            return qualify_notebook_recovery(publisher, native, current, now)
        if ref in (EDITORIAL_TAG, WORKSHOP_EDITION_TAG):
            expected = WORKSHOP_EDITION_PARENT if ref == WORKSHOP_EDITION_TAG else EDITORIAL_PARENT
            parent_matches = native.canonical_json_hash(current.authority()) == expected
            status = "approved_editorial" if parent_matches else "editorial_parent_changed"
            return {"status": status, "publish": parent_matches}
    except native.PublishError as error:
        raise FallbackError("the publisher could not verify current release authority") from error
    if ref != daily_tag(now):
        return {"status": "expired_publication_date", "publish": False}
    if not current.generation_id or not current.published_at:
        raise FallbackError("a certified serving generation is required")
    published = native.parse_rfc3339(current.published_at, "publication time")
    due = now - published >= MAX_RELEASE_AGE
    return {"status": "overdue" if due else "recent_publication", "publish": due,
            "published_at": published.isoformat(), "checked_at": now.isoformat()}


def main() -> int:
    cli = argparse.ArgumentParser(description=__doc__)
    modes = cli.add_subparsers(dest="mode", required=True)
    request = modes.add_parser("request")
    request.add_argument("--repo", type=Path, required=True)
    request.add_argument("--apply", action="store_true")
    modes.add_parser("identity")
    qualify = modes.add_parser("qualify")
    qualify.add_argument("--runtime-dir", type=Path, required=True)
    qualify.add_argument("--sql-source", type=Path, required=True)
    parent = modes.add_parser("locale-parent")
    parent.add_argument("--runtime-dir", type=Path, required=True)
    parent.add_argument("--sql-source", type=Path, required=True)
    args = cli.parse_args()
    try:
        if args.mode == "request":
            result = request_fallback(args.repo, dt.datetime.now(tz=dt.timezone.utc), apply=args.apply)
        elif args.mode == "locale-parent":
            result = capture_locale_parent(args.runtime_dir, args.sql_source)
        else:
            source = verify_workflow_identity(Path.cwd(), dict(os.environ))
            result = {"status": source}
            if args.mode == "qualify":
                result = {"status": "scheduled", "publish": True} if source == "scheduled" else check_release_age(
                    args.runtime_dir, args.sql_source, os.environ["GITHUB_REF"],
                )
                if result["publish"]:
                    require_qualified_reader_epochs(args.runtime_dir, args.sql_source)
                with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
                    output.write("publish=" + str(result["publish"]).lower() + "\n")
    except (FallbackError, OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        reason = str(error) if isinstance(error, ReaderQualificationError) else type(error).__name__
        print(json.dumps({"status": "blocked", "error": reason}), file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
