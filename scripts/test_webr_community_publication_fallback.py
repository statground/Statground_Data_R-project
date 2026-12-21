from __future__ import annotations

import contextlib
from contextlib import nullcontext
import datetime as dt
import io
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import call, patch

import webr_community_publication_fallback as fallback


NOW = dt.datetime(2026, 12, 12, 15, 5, tzinfo=dt.timezone.utc)
HEAD = "a" * 40
TAG = fallback.TAG_PREFIX + "2026-12-13"
REPO = Path("/example/source")


class DailySupplementTest(unittest.TestCase):
    def test_timer_does_not_push_when_the_generation_is_recent_or_tag_exists(self):
        for existing in (False, True):
            refs = {fallback.MAIN: HEAD, **({TAG: HEAD} if existing else {})}
            with patch.object(fallback, "git", return_value=fallback.GIT_ORIGIN) as git, \
                    patch.object(fallback, "remote_refs", return_value=refs), \
                    patch.object(fallback, "public_generation", return_value=NOW - dt.timedelta(hours=24)) as current:
                result = fallback.request_fallback(REPO, NOW, apply=True)
            self.assertEqual(result["status"], "already_requested_today" if existing else "recent_publication")
            self.assertEqual(result["tag"], TAG)
            self.assertEqual(current.called, not existing)
            git.assert_called_once_with(REPO, "remote", "get-url", "origin")

    def test_timer_only_pushes_the_overdue_current_main_once(self):
        changed_head = "b" * 40
        for apply, git_head in ((False, HEAD), (True, HEAD), (True, changed_head)):
            with self.subTest(apply=apply, git_head=git_head):
                with patch.object(fallback, "git", side_effect=[fallback.GIT_ORIGIN, "", git_head, ""]) as git, \
                        patch.object(fallback, "remote_refs", side_effect=[{fallback.MAIN: HEAD}, {TAG: HEAD}]) as refs, \
                        patch.object(fallback, "qualified_source_ready", return_value=True), \
                        patch.object(fallback, "public_generation", return_value=NOW - dt.timedelta(hours=25)):
                    if git_head != HEAD:
                        with self.assertRaisesRegex(fallback.FallbackError, "default branch changed"):
                            fallback.request_fallback(REPO, NOW, apply=apply)
                        self.assertNotIn(call(REPO, "push", "--quiet", "origin", f"{HEAD}:{TAG}"), git.call_args_list)
                        continue
                    result = fallback.request_fallback(REPO, NOW, apply=apply)
                self.assertEqual(result, {"status": "requested" if apply else "would_request", "tag": TAG, "head": HEAD})
                self.assertEqual(git.call_count, 4 if apply else 1)
                self.assertEqual(refs.call_count, 2 if apply else 1)

    def test_unqualified_main_leaves_the_daily_tag_available(self):
        with patch.object(fallback, "git", side_effect=[fallback.GIT_ORIGIN, "", HEAD]) as git, \
                patch.object(fallback, "remote_refs", return_value={fallback.MAIN: HEAD}), \
                patch.object(fallback, "qualified_source_ready", return_value=False), \
                patch.object(fallback, "public_generation", return_value=NOW - dt.timedelta(hours=25)):
            result = fallback.request_fallback(REPO, NOW, apply=True)
        self.assertEqual(result["status"], "waiting_for_qualified_source")
        self.assertNotIn(call(REPO, "push", "--quiet", "origin", f"{HEAD}:{TAG}"), git.call_args_list)

    def test_source_lineage_requires_only_the_selector_to_differ(self):
        selection = {"source_binding": {"data_source_sha": "b" * 40}}
        source = f'"""Selector."""\nPRELEASE_RUNTIME_SOURCE_SELECTION = {selection!r}\n'
        for files, expected in ((fallback.SELECTOR, True), (fallback.SELECTOR + "\ncmd/notebook", False)):
            with patch.object(fallback, "git", side_effect=[source, "", files]):
                self.assertIs(fallback.qualified_source_ready(REPO, HEAD), expected)

    def test_protected_runner_requires_the_expected_identity_and_current_main(self):
        base = {"GITHUB_EVENT_NAME": "push", "GITHUB_SHA": HEAD, "GITHUB_REF": TAG, "GITHUB_ACTOR": "statground",
                "GITHUB_REPOSITORY": fallback.REPOSITORY, "GITHUB_RUN_ATTEMPT": "1"}
        with patch.object(fallback, "git", return_value=HEAD), \
                patch.object(fallback, "remote_refs", return_value={fallback.MAIN: HEAD, TAG: HEAD}):
            self.assertEqual(fallback.verify_workflow_identity(REPO, base), "fallback")
        for overrides in (
            {"GITHUB_ACTOR": "other-account"}, {"GITHUB_RUN_ATTEMPT": "2"}, {"GITHUB_EVENT_NAME": "workflow_dispatch"},
            {"GITHUB_REF": "refs/tags/webr-community-publish-signed-prepare-20261212-once"},
            {"GITHUB_REF": fallback.TAG_PREFIX + "2026-12-13-extra"},
        ):
            with self.subTest(overrides=overrides):
                with patch.object(fallback, "git") as git:
                    with self.assertRaises(fallback.FallbackError):
                        fallback.verify_workflow_identity(REPO, {**base, **overrides})
                    git.assert_not_called()
        with patch.object(fallback, "git", return_value=HEAD), \
                patch.object(fallback, "remote_refs", return_value={fallback.MAIN: "b" * 40, TAG: HEAD}):
            with self.assertRaisesRegex(fallback.FallbackError, "current default branch"):
                fallback.verify_workflow_identity(REPO, base)
        with patch.object(fallback, "git") as git:
            self.assertEqual(fallback.verify_workflow_identity(
                REPO, {**base, "GITHUB_EVENT_NAME": "schedule", "GITHUB_REF": fallback.MAIN},
            ), "scheduled")
            git.assert_not_called()

    def test_workshop_editions_accept_only_the_exact_once_tag_and_parent(self):
        tag = fallback.WORKSHOP_EDITION_TAG
        env = {"GITHUB_EVENT_NAME": "push", "GITHUB_SHA": HEAD, "GITHUB_REF": tag,
               "GITHUB_ACTOR": "statground", "GITHUB_REPOSITORY": fallback.REPOSITORY,
               "GITHUB_RUN_ATTEMPT": "1"}
        with patch.object(fallback, "git", return_value=HEAD), patch.object(
            fallback, "remote_refs", return_value={fallback.MAIN: HEAD, tag: HEAD},
        ):
            self.assertEqual(fallback.verify_workflow_identity(REPO, env), "approved_editorial")
            with self.assertRaises(fallback.FallbackError):
                fallback.verify_workflow_identity(REPO, {**env, "GITHUB_REF": tag + "-copy"})
        current = SimpleNamespace(authority=lambda: {})
        publisher = SimpleNamespace(latest_state=lambda: current, database_now=lambda: NOW)
        for parent, allowed in ((fallback.WORKSHOP_EDITION_PARENT, True), ("b" * 64, False)):
            native = SimpleNamespace(canonical_json_hash=lambda _authority: parent)
            with patch.object(fallback, "native_publisher", return_value=(native, publisher)):
                self.assertIs(fallback.check_release_age(REPO, REPO, tag)["publish"], allowed)

    def test_exact_notebook_recovery_accepts_only_approved_parent_and_source(self):
        names = ("s1r1", "s1r2", "s2r1", "s2r2")
        expected = [
            {"share_id": identity, "source_action": "publish_webr_editorial_notebook",
             "source_commit": commit, "document_sha256": document}
            for identity, (commit, document) in sorted(fallback.NOTEBOOK_RECOVERY_VISIBLE.items())
        ]
        source = {name: expected for name in names}
        current = SimpleNamespace(authority=lambda: {})
        native = SimpleNamespace(ENDPOINT_NAMES=names,
                                 canonical_json_hash=lambda data: fallback.NOTEBOOK_RECOVERY_PARENT)
        publisher = SimpleNamespace(all_queries=lambda *args: source)
        self.assertTrue(fallback.qualify_notebook_recovery(publisher, native, current, NOW)["publish"])
        self.assertFalse(fallback.qualify_notebook_recovery(
            publisher, native, current, NOW + dt.timedelta(days=1))["publish"])
        native.canonical_json_hash = lambda data: "changed"
        self.assertFalse(fallback.qualify_notebook_recovery(publisher, native, current, NOW)["publish"])
        native.canonical_json_hash = lambda data: fallback.NOTEBOOK_RECOVERY_PARENT
        source[names[0]] = expected + [{"share_id": fallback.NOTEBOOK_RECOVERY_WITHDRAWN}]
        with self.assertRaisesRegex(fallback.FallbackError, "source state differs"):
            fallback.qualify_notebook_recovery(publisher, native, current, NOW)

    def test_publisher_uses_exact_24_hour_release_time_and_korean_date(self):
        for elapsed, tag, status in (
            (dt.timedelta(hours=23, minutes=59, seconds=59), TAG, "recent_publication"),
            (dt.timedelta(hours=24), TAG, "overdue"),
            (dt.timedelta(hours=24, minutes=1), fallback.TAG_PREFIX + "2026-12-12", "expired_publication_date"),
        ):
            with self.subTest(status=status):
                publisher = SimpleNamespace(
                    latest_state=lambda: SimpleNamespace(generation_id="generation", published_at=(NOW - elapsed).isoformat()),
                    database_now=lambda: NOW,
                )
                native = SimpleNamespace(
                    ENDPOINT_NAMES=("s1r1", "s1r2", "s2r1", "s2r2"),
                    Endpoint=lambda name, config: (name, config),
                    Client=lambda binary, endpoints: (binary, endpoints),
                    Publisher=lambda client, endpoints: publisher,
                    parse_rfc3339=lambda value, field: dt.datetime.fromisoformat(value),
                )
                with patch.dict(sys.modules, {"webr_community_generation_publisher": native}), \
                        patch.object(sys, "path", sys.path.copy()):
                    check = fallback.check_release_age(Path("/example/runtime"), Path("/example/sql"), tag)
                self.assertEqual(check["status"], status)
                self.assertEqual(check["publish"], status == "overdue")

    def test_early_qualification_uses_the_existing_authenticated_reader_inventory(self):
        rows = tuple(SimpleNamespace(app_service="web-r", instance_id=identity, inventory_endpoint=f"https://{identity}.example")
                     for identity in ("test", "production"))
        inventory = SimpleNamespace(revision=3, readers=rows)
        selection = {"bundle_sha256": "a" * 64}
        bundle = {"readers": {reader.instance_id: {"reader_epoch_uuid": reader.instance_id} for reader in rows}}
        native = SimpleNamespace(READER_CONFIG_SCHEMA="reader-config", parse_reader_inventory=lambda path: inventory,
                                 PublishError=ValueError)
        for production_epoch in ("production", "restarted"):
            with self.subTest(production_epoch=production_epoch), \
                    patch.object(fallback, "native_publisher") as publish, \
                    patch.object(fallback, "prelease_source_selection", return_value=selection), \
                    patch.object(fallback, "public_owner_bytes", return_value=b"source-selected-bundle"), \
                    patch.object(fallback, "validate_prelease_bundle", return_value=bundle) as validate:
                publish.return_value = (native, SimpleNamespace(discover_readers=lambda got: [
                    SimpleNamespace(reader=reader, reader_epoch_uuid=epoch)
                    for reader, epoch in zip(got.readers, ("test", production_epoch))
                ]))
                if production_epoch == "production":
                    fallback.require_qualified_reader_epochs(Path("/example/runtime"), Path("/example/sql"))
                else:
                    with self.assertRaisesRegex(fallback.ReaderQualificationError, "qualified_reader_epoch_changed"):
                        fallback.require_qualified_reader_epochs(Path("/example/runtime"), Path("/example/sql"))
                self.assertEqual(validate.call_args.args[1]["reader_inventory_revision"], 3)
                self.assertEqual(validate.call_args.args[2], selection)

    def test_stale_reader_epoch_stops_before_publication_is_admitted(self):
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(fallback, "verify_workflow_identity", return_value="scheduled"), \
                patch.object(fallback, "require_qualified_reader_epochs") as check:
            output = Path(temporary) / "output"
            args = ["publication", "qualify", "--runtime-dir", temporary, "--sql-source", "statground-sql"]
            check.side_effect = [fallback.ReaderQualificationError("qualified_reader_epoch_changed"), None]
            with patch.object(sys, "argv", args), patch.dict(os.environ, {"GITHUB_OUTPUT": str(output)}):
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()) as error:
                    self.assertEqual(fallback.main(), 2)
                    self.assertEqual(json.loads(error.getvalue())["error"], "qualified_reader_epoch_changed")
                    self.assertFalse(output.exists())
                    self.assertEqual(fallback.main(), 0)
            self.assertEqual(output.read_text(), "publish=true\n")


    def test_cdn_locale_parent_requires_both_steady_public_authorities(self):
        token = "a" * 64
        authority = {"generation": "2026-12-15 00:00:00.123456"}
        native = SimpleNamespace(canonical_json_hash=lambda value: token)
        publisher = SimpleNamespace(latest_state=lambda: SimpleNamespace(authority=lambda: authority))
        public = ("https://www.web-r.org", "https://web-r.org")

        def response_for(request, *, changed=False):
            url = request.full_url
            self.assertIn(url, {host + "/community/ajax_list/?page=1&lang=ko" for host in public})
            headers = {"X-WebR-Publication-Phase-Community": "steady",
                       "X-WebR-Publication-Authority-Community": "b" * 64 if changed else token}
            return nullcontext(SimpleNamespace(status=200, geturl=lambda: url, headers=headers))

        with patch.object(fallback, "native_publisher", return_value=(native, publisher)):
            with patch.object(fallback.urllib.request, "urlopen", side_effect=lambda req, timeout: response_for(req)) as get:
                self.assertEqual(fallback.capture_locale_parent(REPO, REPO), authority)
                self.assertEqual(get.call_count, 2)
            with patch.object(fallback.urllib.request, "urlopen", side_effect=lambda req, timeout: response_for(
                    req, changed=req.full_url.startswith(public[1] + "/"))):
                with self.assertRaisesRegex(fallback.FallbackError, "differs across public hosts"):
                    fallback.capture_locale_parent(REPO, REPO)


if __name__ == "__main__":
    unittest.main()
