from datetime import datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from owned_publication import Blocked, canonical, digest
import webr_owned_notebook_daily as daily
import webr_owned_notebook_testgo as testgo


SLUG = "2026-12-16-reviewed-notebook"
SLOT = "2026-12-16T09:30:00+09:00"
SHA = "a" * 40
BRANCH = "refs/heads/dot/notebook-" + SLUG


class DailyNotebookTest(unittest.TestCase):
    def test_owner_intake_keeps_the_existing_schedule_and_requires_ready_pr(self):
        now = datetime.fromisoformat(SLOT)
        remote = {BRANCH: SHA, "refs/pull/7/head": SHA, "refs/pull/7/merge": "b" * 40}
        marker = {"schema": "webr.owned-notebook-ready.v1", "id": SLUG, "published_at": SLOT}
        with (patch.object(daily, "refs", return_value=remote) as refs,
              patch.object(daily, "exact_repo"),
              patch.object(daily, "git", side_effect=[b"", SHA.encode(), b"publish-ready.json", canonical(marker)])):
            self.assertIsNone(daily.discover(Path("/private"), now.replace(minute=29)))
            refs.assert_not_called()
            pr, body = daily.discover(Path("/private"), now)
            self.assertEqual((pr, body["content_ids"], body["run_key"]), (7, [SLUG], SLOT))
            remote.pop("refs/pull/7/merge")
            self.assertIsNone(daily.discover(Path("/private"), now))

    def test_locale_backfill_reuses_original_slot_and_exact_commit(self):
        repo = Path("/private")
        pull = "refs/pull/7/head"
        with (patch.object(daily, "refs", return_value={pull: SHA}),
              patch.object(daily, "git"),
              patch.object(daily, "exact_repo")):
            request = daily.discover_locale_backfill(repo, 7, SLUG)
            self.assertEqual(request["content_ids"], [SLUG])
            self.assertEqual(request["run_key"], SLOT)
            self.assertEqual(request["commit_sha"], SHA)
            self.assertEqual(daily.discover_locale_backfill(repo, 7, SLUG), request)
        with (patch.object(daily, "refs", side_effect=[{pull: SHA}, {pull: "c" * 40}]),
              patch.object(daily, "git"),
              patch.object(daily, "exact_repo")):
            with self.assertRaisesRegex(Blocked, "head_changed"):
                daily.discover_locale_backfill(repo, 7, SLUG)

    def test_locale_queue_reuses_existing_feed_path_and_requires_its_previous_editions(self):
        publisher = daily.publisher
        original = {"title": "Notebook", "description": "Original", "data_markdown": [], "data_rcode": [],
                    "data_rcode_result": [], "data_rpackage": [], "data_meta": {"version": "split-v1"}}
        old = {"schema": "webr.testgo-notebook-request.v1", "id": SLUG}
        new = {"schema": publisher.OWNED_SCHEMA, "id": SLUG, "pr": 7, "commit": SHA, "published_at": SLOT,
               "operation": publisher.LOCALE_OPERATION, publisher.LOCALE_BASE: publisher.notebook_source_sha256(original),
               publisher.PREVIOUS_LOCALES: publisher.notebook_locales_sha256(original)}
        translated = {**original, "data_meta": {**original["data_meta"], "editorial_locales": {"variants": {"en": {}}}}}
        main, feed = "refs/heads/main", "refs/heads/" + daily.FEED
        current_main, current_feed = "b" * 40, "c" * 40
        review = {main: current_main, feed: current_feed, "refs/pull/7/head": SHA}
        writes = []

        def git(_repo, *args):
            if args[0] == "ls-tree":
                return b"exists" if args[-1] == daily.READY + SLUG + ".zip" else b""
            if args[0] == "show":
                return b"prior bundle" if args[-1].startswith(current_feed) else canonical(old)
            if args[0] == "push":
                writes.append(args)
            return b""

        with (patch.object(daily, "refs", return_value=review),
              patch.object(daily, "git", side_effect=git),
              patch.object(daily, "commit_file", side_effect=["1" * 40, "2" * 40]) as commit,
              patch.object(publisher, "load_bundle", side_effect=[(new, translated, None), (old, original, None)])):
            self.assertEqual(daily.queue_publication(Path("/fixture"), new, b"new bundle"), "queued")
        self.assertEqual([call.args[2] for call in commit.call_args_list],
                         [daily.REQUESTS + SLUG + ".json", daily.READY + SLUG + ".zip"])
        self.assertEqual(writes, [("push", "--atomic", "origin", "1" * 40 + ":" + main, "2" * 40 + ":" + feed)])
        with (patch.object(daily, "refs", return_value=review),
              patch.object(daily, "git", side_effect=git),
              patch.object(daily, "commit_file") as commit,
              patch.object(publisher, "load_bundle", side_effect=[(new, translated, None), (old, translated, None)])):
            with self.assertRaisesRegex(Blocked, "locale_queue_source"):
                daily.queue_publication(Path("/fixture"), new, b"new bundle")
            commit.assert_not_called()

    def test_signed_testgo_replay_does_not_restart_or_replace_an_existing_record(self):
        key = Ed25519PrivateKey.generate()
        config = {"public_key": key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()}
        request = {"app": "webr", "job_type": "notebook.preview", "repository": daily.SOURCE,
                   "target_environment": "testgo", "content_ids": [SLUG], "run_key": SLOT}
        record = {"id": SLUG, "created_at": SLOT, "title": "Verified Notebook"}
        candidate = {"schema": testgo.SCHEMA, "entries": [record]}
        envelope = {"schema": "webr.owned-notebook-testgo-stage.v1", "request": request,
                    "job_id": digest(canonical(request)), "catalog": candidate, "artifact_sha256": "c" * 64}
        signed = {**envelope, "signature": key.sign(canonical(envelope)).hex()}
        with TemporaryDirectory() as tab:
            catalog = Path(tab) / "catalog.json"
            other = {"id": "existing-other-id"}
            catalog.write_bytes(canonical({"schema": testgo.SCHEMA, "entries": [other]}))
            with (patch.object(testgo, "TARGET", catalog),
                  patch.object(testgo, "inspect", return_value={
                      "Health": {"Status": "healthy"}, "StartedAt": "same-process",
                  }),
                  patch.object(testgo, "verify_reader") as verify_reader,
                  patch.object(testgo, "docker") as docker):
                self.assertEqual(testgo.apply(config, dict(signed))["state"], "applied")
                self.assertEqual(testgo.apply(config, dict(signed))["state"], "already_present")
                with self.assertRaises(InvalidSignature):
                    testgo.apply(config, {**signed, "artifact_sha256": "d" * 64})
                self.assertEqual(json.loads(catalog.read_bytes())["entries"], [other, record])
                self.assertEqual(verify_reader.call_count, 2)
                docker.assert_not_called()

    def test_retire_exact_native_notebook_only_after_both_readers_pass(self):
        key = Ed25519PrivateKey.generate()
        config = {"public_key": key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()}
        request = {"app": "webr", "job_type": "notebook.preview", "repository": daily.SOURCE,
                   "target_environment": "testgo", "content_ids": [SLUG], "run_key": SLOT}
        record = {"id": SLUG, "created_at": SLOT, "title": "Verified Notebook"}
        other = {"id": "another-existing-notebook"}
        original = canonical({"schema": testgo.SCHEMA, "entries": [other, record]})
        envelope = {"request": request, "job_id": digest(canonical(request)),
                    "catalog": {"schema": testgo.SCHEMA, "entries": [record]}, "artifact_sha256": "d" * 64}

        def input_for(action):
            body = {**envelope, "schema": action}
            return {**body, "signature": key.sign(canonical(body)).hex()}

        with TemporaryDirectory() as work:
            catalog = Path(work) / "catalog.json"
            catalog.write_bytes(original)
            with (patch.object(testgo, "TARGET", catalog),
                  patch.object(testgo, "inspect", return_value={
                      "Health": {"Status": "healthy"}, "StartedAt": "same-process",
                  }),
                  patch.object(testgo, "reader_has_notebook", side_effect=[True, False]) as readers,
                  patch.object(testgo, "verify_reader") as verify_reader):
                with self.assertRaisesRegex(RuntimeError, "both public readers"):
                    testgo.apply(config, input_for(testgo.RETIRE))
                self.assertEqual(catalog.read_bytes(), original)
                readers.side_effect = None
                readers.return_value = True
                verify_reader.side_effect = RuntimeError("testgo reader did not reload")
                with self.assertRaisesRegex(RuntimeError, "did not reload"):
                    testgo.apply(config, input_for(testgo.RETIRE))
                self.assertEqual(catalog.read_bytes(), original)
                verify_reader.side_effect = None
                self.assertEqual(testgo.apply(config, input_for(testgo.RETIRE))["state"], "retired")
                self.assertEqual(testgo.apply(config, input_for(testgo.RETIRE))["state"], "already_native")
                self.assertEqual(testgo.apply(config, input_for(testgo.STAGE))["state"], "already_native")
                self.assertEqual(json.loads(catalog.read_bytes())["entries"], [other])

    def test_signed_locale_backfill_updates_and_retires_one_existing_catalog_id(self):
        key = Ed25519PrivateKey.generate()
        config = {"public_key": key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()}
        request = {"app": "webr", "job_type": "notebook.preview", "repository": daily.SOURCE,
                   "target_environment": "testgo", "content_ids": [SLUG], "run_key": SLOT}
        source = {"id": SLUG, "created_at": SLOT, "title": "Notebook", "description": "Original",
                  "data_markdown": [], "data_rcode": [], "data_rcode_result": [], "data_rpackage": [],
                  "data_meta": {"version": "split-v1"}}
        localized = {**source, "data_meta": {**source["data_meta"], "editorial_locales": {
            "schema": daily.publisher.LOCALE_SCHEMA,
            "variants": {code: {"title": code} for code in daily.publisher.SUPPORTED_LANGUAGES},
        }}}
        other = {"id": "untouched-id"}

        def signed(action):
            envelope = {"schema": action, "request": request, "job_id": digest(canonical(request)),
                        "artifact_sha256": "d" * 64, testgo.LOCALE_BASE: testgo.source_digest(source),
                        testgo.PREVIOUS_LOCALES: testgo.locale_digest(source),
                        "catalog": {"schema": testgo.SCHEMA, "entries": [localized]}}
            return {**envelope, "signature": key.sign(canonical(envelope)).hex()}

        with TemporaryDirectory() as work:
            catalog = Path(work) / "catalog.json"
            catalog.write_bytes(canonical({"schema": testgo.SCHEMA, "entries": [other, source]}))
            legacy_retired = Path(work) / (SLUG + ".owned-testgo-retired.sha256")
            legacy_retired.write_text(digest(canonical(source)))
            with (patch.object(testgo, "TARGET", catalog),
                  patch.object(testgo, "inspect", return_value={"Health": {"Status": "healthy"},
                                                               "StartedAt": "same-process"}),
                  patch.object(testgo, "source_document", return_value={**source, "title": "changed"}) as reader,
                  patch.object(testgo, "reader_has_notebook", return_value=True),
                  patch.object(testgo, "verify_reader")):
                with self.assertRaisesRegex(ValueError, "public source differs"):
                    testgo.apply(config, signed(testgo.STAGE_LOCALES))
                self.assertEqual(json.loads(catalog.read_bytes())["entries"], [other, source])
                reader.return_value = source
                self.assertEqual(testgo.apply(config, signed(testgo.STAGE_LOCALES))["state"], "applied")
                self.assertEqual(testgo.apply(config, signed(testgo.STAGE_LOCALES))["state"], "already_present")
                self.assertEqual(json.loads(catalog.read_bytes())["entries"], [other, localized])
                reader.return_value = localized
                self.assertEqual(testgo.apply(config, signed(testgo.RETIRE_LOCALES))["state"], "retired")
                self.assertEqual(testgo.apply(config, signed(testgo.STAGE_LOCALES))["state"], "already_native")
                self.assertEqual(json.loads(catalog.read_bytes())["entries"], [other])
                self.assertEqual(legacy_retired.read_text(), digest(canonical(source)))
                newer = json.loads(canonical(localized))
                newer["data_meta"]["editorial_locales"]["variants"]["en"]["title"] = "Newer title"
                reader.return_value = newer
                with self.assertRaisesRegex(ValueError, "differs from the signed testgo parent"):
                    testgo.apply(config, signed(testgo.STAGE_LOCALES))

    def test_pending_day_recovers_without_reopening_the_next_slot(self):
        config = {"repository_path": "/owner/source"}
        now = datetime.fromisoformat(SLOT)
        body = {"commit_sha": SHA, "run_key": SLOT, "content_ids": [SLUG]}
        with (TemporaryDirectory() as work,
              patch.object(daily, "git", return_value=f"git@github.com:{daily.SOURCE}.git".encode()),
              patch.object(daily, "discover", side_effect=[(7, body), None, None]),
              patch.object(daily, "process", side_effect=[Blocked("notebook_owner_git_unavailable"),
                                                        {"state": "queued"}]) as process):
            state = Path(work)
            with self.assertRaisesRegex(Blocked, "git_unavailable"):
                daily.run(state, config, None, now)
            self.assertEqual(daily.run(state, config, None, now.replace(day=17)), {"state": "queued"})
            self.assertEqual(daily.run(state, config, None, now.replace(day=17)), {"state": "nothing_due"})
            self.assertEqual(process.call_count, 2)
            process.assert_called_with(state, config, None, 7, body)


if __name__ == "__main__":
    unittest.main()
