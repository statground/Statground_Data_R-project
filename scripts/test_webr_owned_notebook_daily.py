from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from owned_publication import Blocked, canonical, digest
import owned_publication_workers as workers
import rebind_webr_notebook_testgo as binding
import webr_owned_notebook_daily as daily
import webr_owned_notebook_testgo as testgo


SLUG = "2026-12-16-reviewed-notebook"
SLOT = "2026-12-16T09:30:00+09:00"
SHA = "a" * 40
BRANCH = "refs/heads/dot/notebook-" + SLUG


class DailyNotebookTest(unittest.TestCase):
    def test_cached_preview_must_have_all_daily_locales_without_reexecuting_r(self):
        job = {"job_id": "a" * 64, "request": {"job_type": "notebook.preview", "content_ids": [SLUG]}}
        with TemporaryDirectory() as directory:
            root = Path(directory)
            jobs = workers.Jobs(root)
            target = root / "artifacts" / job["job_id"]
            target.mkdir(parents=True)

            def store_preview(spec):
                compiled = canonical(spec)
                archive = workers.deterministic_zip(SLUG, {"input.json": compiled})
                (target / "artifact.zip").write_bytes(archive)
                (target / "manifest.json").write_bytes(canonical({
                    "schema": "owned-publication.artifact.v1", "artifact_sha256": digest(archive),
                    "archive_root": SLUG, "files": {"input.json": digest(compiled)},
                }))

            required = {"require_notebook_locales": True}
            with patch.dict(workers.BUILD, {"notebook.preview": None}):
                store_preview({})
                self.assertEqual(workers.materialize_artifact(jobs, job, {}).directory, target)
                with self.assertRaisesRegex(Blocked, "notebook_owner_locale_editions_missing"):
                    workers.materialize_artifact(jobs, job, required)
                variants = {code: {} for code in workers.notebook.SUPPORTED_LANGUAGES}
                store_preview({"locales": {"variants": variants}})
                self.assertEqual(workers.materialize_artifact(jobs, job, required).directory, target)

    def test_testgo_stage_reports_only_known_child_refusals(self):
        key = Ed25519PrivateKey.generate()
        job = {"request": {}, "job_id": "a" * 64}
        artifact = SimpleNamespace(zip_sha256="b" * 64)
        for stderr, reason in (
            (b"private detail\ntestgo_reader_binding_changed\n", "notebook_owner_testgo_reader_binding_changed"),
            (b"private detail\n", "notebook_owner_testgo_stage_failed"),
        ):
            failure = subprocess.CalledProcessError(1, ["sudo"], stderr=stderr)
            with self.subTest(reason=reason), patch.object(daily.subprocess, "run", side_effect=failure):
                with self.assertRaises(Blocked) as refusal:
                    daily.testgo_stage(key, job, b"{}", artifact)
                self.assertEqual(str(refusal.exception), reason)

    def test_missing_bound_container_refuses_without_disclosing_docker_output(self):
        missing = subprocess.CalledProcessError(1, ["docker"], stderr=b"Error: No such object: private-identity")
        with patch.object(testgo, "docker", side_effect=missing):
            with self.assertRaises(testgo.ReaderRefused) as refusal:
                testgo.inspect({"container": "private-identity"})
        self.assertEqual(str(refusal.exception), "testgo_reader_binding_changed")

    def test_rebind_preserves_owner_key_and_restores_config_if_reader_changes(self):
        with TemporaryDirectory() as work:
            folder = Path(work)
            config = folder / "reader.json"
            before = canonical({"container": "old", "image": "old", "public_key": "existing-owner-key"})
            config.write_bytes(before)
            config.chmod(0o600)
            real_lstat = Path.lstat

            def root_owned(path):
                metadata = list(real_lstat(path))
                if path in (folder, config):
                    metadata[4] = 0
                return os.stat_result(metadata)

            with (patch.object(binding, "CONFIG", config), patch.object(binding, "TARGET", folder / "catalog.json"),
                  patch.object(Path, "lstat", root_owned), patch.object(binding.os, "fchown"),
                  patch.object(binding, "approved_reader", return_value="stable") as reader):
                result = binding.rebind(digest(before), "new-container", "new-image", "source", False)
                self.assertEqual(result["state"], "ready_to_bind")
                self.assertEqual(config.read_bytes(), before)
                reader.side_effect = ["stable", "restarted"]
                with self.assertRaisesRegex(RuntimeError, "changed_during_rebind"):
                    binding.rebind(digest(before), "new-container", "new-image", "source", True)
                self.assertEqual(config.read_bytes(), before)
                reader.side_effect = None
                updated = binding.rebind(digest(before), "new-container", "new-image", "source", True)
                self.assertEqual(updated["state"], "bound")
                self.assertEqual(json.loads(config.read_bytes()), {
                    "container": "new-container", "image": "new-image", "public_key": "existing-owner-key",
                })
                with self.assertRaisesRegex(RuntimeError, "config_changed"):
                    binding.rebind(digest(before), "another", "another", "source", True)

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

    def test_missing_locales_hold_only_the_pinned_manuscript(self):
        config = {"repository_path": "/owner/source"}
        now = datetime.fromisoformat(SLOT).replace(day=17)
        old = {"commit_sha": SHA, "run_key": SLOT, "content_ids": [SLUG]}
        new = {"commit_sha": "b" * 40, "run_key": now.isoformat(), "content_ids": ["2026-12-17-reviewed-notebook"]}
        reason = "notebook_owner_locale_editions_missing"
        hold = {"pr": 9, "reason": reason, "commit_sha": SHA}
        with (TemporaryDirectory() as work,
              patch.object(daily, "git", return_value=f"git@github.com:{daily.SOURCE}.git".encode()),
              patch.object(daily, "refs", return_value={"refs/pull/9/head": SHA}),
              patch.object(daily, "process", side_effect=[Blocked(reason), {"state": "queued"}]) as process):
            state = Path(work)
            intents = state / "intents"
            intents.mkdir(mode=0o700)
            original = intents / "2026-12-16.json"
            daily.save_intent(original, {"pr": 9, "request": old})
            daily.save_intent(intents / "2026-12-17.json", {"pr": 11, "request": new})
            self.assertEqual(daily.run(state, config, None, now), {"state": "queued", "review_holds": [hold]})
            self.assertEqual(daily.run(state, config, None, now), {"state": "review_pending", "review_holds": [hold]})
            self.assertEqual(json.loads(original.read_bytes())["request"], old)
            self.assertEqual(process.call_count, 2)
            process.assert_called_with(state, config, None, 11, new)


    def test_incomplete_pr_resumes_only_as_same_slot_and_pr(self):
        request = {"commit_sha": SHA, "run_key": SLOT, "content_ids": [SLUG],
                   "idempotency_key": "notebook:" + SLUG}
        head = "b" * 40
        revised = {**request, "commit_sha": head}
        repo = Path("/owner/source")
        intent = {"pr": 9, "request": request}
        with (patch.object(daily, "refs", return_value={"refs/pull/9/head": head}),
              patch.object(daily, "git", return_value=SHA.encode()) as git,
              patch.object(daily, "discover") as discover):
            discover.return_value = (11, revised)
            self.assertIsNone(daily.supersede_incomplete_intent(repo, intent))
            discover.return_value = (9, {**revised, "run_key": "2026-12-17T09:30:00+09:00"})
            self.assertIsNone(daily.supersede_incomplete_intent(repo, intent))
            git.assert_not_called()
            discover.return_value = (9, revised)
            self.assertEqual(daily.supersede_incomplete_intent(repo, intent), {
                "pr": 9, "supersedes": SHA,
                "request": {**revised, "idempotency_key": request["idempotency_key"] + ":" + head},
            })
            git.assert_called_once_with(repo, "merge-base", SHA, head)


if __name__ == "__main__":
    unittest.main()
