from datetime import datetime
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PrivateFormat, NoEncryption, PublicFormat

from export_community_cdn import go_canonical_json_bytes
from webr_owned_projection_protocol import canonical, save, sha, sign_community_cdn
import webr_community_candidate_release as release
import webr_owned_community_worker as owner
import webr_owned_projection_client as client


class CommunityExchangeTest(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        for name in ("community-schedule", "community-inbox", "community-outbox", "jobs"):
            (root / name).mkdir(mode=0o700)
        self.now = datetime.fromisoformat("2026-12-23T03:07:20+09:00")
        self.head = "1" * 40
        self.sql = "2" * 40
        self.parent = {"generation": "2026-12-22 17:31:00.123456", "fence_token": 59}
        self.generation = "2026-12-22 18:07:20.123456"
        self.published = {"generation": self.generation, "cdn_content_hash": "4" * 64}
        self.publication_fence = 60
        self.observed_fence = self.publication_fence
        self.authority = self.parent
        self.cdn_commit = "8" * 40
        self.cdn_proof = b'{"complete":true}\n'
        self.loads = self.exports = self.publications = 0
        self.interrupt = False
        self.handoff = None
        self.signer = Ed25519PrivateKey.generate()
        public_key = self.signer.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        key = self.signer.private_bytes(Encoding.Raw, PrivateFormat.Raw, NoEncryption())
        save(root / "community-schedule" / "receipt.key", ("4" * 64).encode())
        save(root / "community-schedule" / "cdn-public.key", public_key.hex().encode())
        save(root / "signer", key)
        community_settings = root / "community-settings.json"
        notebook_settings = root / "notebook-settings.json"
        save(community_settings, canonical({"data_commit": self.head, "sql_commit": self.sql}))
        save(notebook_settings, canonical({"data_commit": "a" * 40, "sql_commit": "b" * 40}))
        projection = SimpleNamespace(ROOT=root, SETTINGS=notebook_settings, REQUESTER=os.geteuid(),
                                     RUNNER=(os.geteuid(), os.getegid()), Native=self.native,
                                     require_idle_runner=lambda: None)
        self.worker = owner.CommunityWorker(projection, community_settings)
        workspace = root / "controller"
        workspace.mkdir(mode=0o700)
        self.controller = SimpleNamespace(workspace=workspace, signer=root / "signer", cdn=root, export_scripts=root,
                                          env_file=root)
        for target, field, value in ((owner, "native_readback", self.preflight),
                                      (release, "verify_scheduled_authority", self.verify_authority),
                                      (release, "published_proof", lambda _, __: (self.cdn_commit, self.cdn_proof)),
                                      (client, "remote", self.exchange), (client, "export_generation", self.export)):
            override = patch.object(target, field, side_effect=value)
            override.start()
            self.addCleanup(override.stop)

    def preflight(self, _worker, config, _mode):
        self.assertEqual((config["data_commit"], config["sql_commit"]), (self.head, self.sql))
        return {"data_sha": self.head, "sql_sha": self.sql, "scope": "read_only", "publication_executed": False,
                "parent_generation": self.parent["generation"], "testgo_authority_sha256": self.verify_authority(self.parent),
                "publisher_preflight": {"reader_count": 2, "current_generation": self.parent["generation"]}}

    def verify_authority(self, parent):
        self.assertEqual(self.authority, parent)
        return sha(go_canonical_json_bytes(parent))

    def native(self, _config, workspace):
        def parent(generation, *, expected_fence=None):
            self.assertEqual(self.authority["generation"], generation)
            if expected_fence is not None and self.observed_fence != expected_fence:
                raise owner.Blocked("candidate_serving_fence_changed")
            return self.authority

        def load(reserve, *, expected_parent):
            self.assertEqual(expected_parent, self.parent)
            reserve(self.generation)
            self.loads += 1
            projection = {"generation": self.generation, "projection_sha256": "3" * 64}
            save(workspace / "candidate-cdn-projection.json", canonical(projection))
            return canonical({"generation": self.generation, "previous_generation": expected_parent["generation"],
                              "cdn_projection_sha256": projection["projection_sha256"]}), projection

        def rows(generation):
            self.assertEqual(generation, self.generation)
            path = workspace / "candidate-public-rows.jsonl"
            if not path.exists():
                save(path, b'{"uuid":"visible"}\n')
            return path

        def publish(receipt, commit, proof, expected_parent, reserve):
            self.assertEqual(receipt["generation"], self.generation)
            self.assertEqual((commit, proof, expected_parent), (self.cdn_commit, sha(self.cdn_proof), self.parent))
            reserve()
            self.publications += 1
            if self.interrupt:
                raise OSError("lost the writer result")
            self.authority = self.published
            return {**self.published, "fence_token": self.publication_fence}

        return SimpleNamespace(head=self.head, sql_head=self.sql, workspace=workspace, materialize=lambda: None,
                               current_parent=parent, load_candidate=load, capture_public_rows=rows,
                               publish_candidate=publish)

    def exchange(self, action, job_id=None, data=None):
        if action == "community-submit":
            self.handoff = data
        # Run the same authenticated-exchange handler and cross the JSON encoding boundary.
        return json.loads(canonical(self.worker.exchange(action, job_id, data)))

    def export(self, status, _store, _cdn, _scripts, _env_file, _parent, fetch, *, stage_binding):
        self.assertEqual(status["generation"], self.generation)
        files = fetch()
        self.assertEqual(sha(files[client.FILES[0]]), status["loader_receipt_sha256"])
        self.assertEqual(files[client.FILES[2]], b'{"uuid":"visible"}\n')
        self.assertEqual(stage_binding["stage_job_id"], self.worker.status()["stage_job_id"])
        self.exports += 1
        return {**status, "cdn_commit": self.cdn_commit, "proof_sha256": sha(self.cdn_proof)}

    def stage(self):
        ready = self.worker.run(self.now, schedule=True)
        self.assertEqual(ready["state"], "candidate_loaded")
        return ready

    def test_signed_cdn_handoff_runs_once_and_terminal_replay_reads_back(self):
        ready = self.stage()
        (self.worker.outbox / "active.json").unlink()
        self.assertEqual(self.stage(), ready)
        first_queue = client.reconcile_community(self.controller)
        self.assertEqual(first_queue, client.reconcile_community(self.controller))
        completed = self.worker.run(self.now, schedule=False)
        self.assertEqual(completed["state"], "live_verified")
        self.assertEqual(self.worker.exchange("community-submit", ready["stage_job_id"], self.handoff), completed)
        self.assertEqual(client.reconcile_community(self.controller), completed)
        self.assertEqual(self.worker.run(self.now, schedule=True), completed)
        self.assertEqual((self.loads, self.publications), (1, 1))

    def test_bad_signature_cannot_publish_and_a_valid_handoff_can_follow(self):
        ready = self.stage()
        transfer = self.worker.exchange("community-export", ready["stage_job_id"])["transfer"]
        handoff = {"generation": self.generation, "cdn_commit": self.cdn_commit, "proof_sha256": sha(self.cdn_proof),
                   "loader_receipt_sha256": transfer["file_sha256"][client.FILES[0]]}
        raw = sign_community_cdn(Ed25519PrivateKey.generate(), transfer, handoff)
        self.worker.exchange("community-submit", ready["stage_job_id"], raw)
        self.assertEqual(self.worker.run(self.now, schedule=False)["state"], "rejected")
        self.assertEqual(self.publications, 0)
        client.reconcile_community(self.controller)
        self.assertEqual(self.worker.run(self.now, schedule=False)["state"], "live_verified")

    def test_lost_writer_result_holds_the_slot_without_a_second_publication(self):
        ready = self.stage()
        client.reconcile_community(self.controller)
        self.interrupt = True
        with self.assertRaises(OSError):
            self.worker.run(self.now, schedule=False)
        held = self.worker.run(self.now, schedule=False)
        self.assertEqual(held["state"], "blocked")
        self.assertEqual(held["reason"], "community_native_release_outcome_requires_reconciliation")
        self.assertEqual(self.worker.run(datetime.fromisoformat("2026-12-23T03:37:00+09:00"), schedule=True), held)
        self.assertEqual(ready["stage_job_id"], held["stage_job_id"])
        self.assertEqual(self.publications, 1)

    def test_a_new_verified_parent_supersedes_an_unapplied_candidate(self):
        earlier = self.stage()
        client.reconcile_community(self.controller)
        self.parent = self.authority = {"generation": "2026-12-22 18:28:00.123456", "fence_token": 60}
        self.generation = "2026-12-22 18:37:05.123456"
        next_stage = self.worker.run(datetime.fromisoformat("2026-12-23T03:37:05+09:00"), schedule=True)
        self.assertEqual(next_stage["state"], "candidate_loaded")
        self.assertNotEqual(next_stage["stage_job_id"], earlier["stage_job_id"])
        self.assertEqual((self.loads, self.publications), (2, 0))
        with self.assertRaisesRegex(ValueError, "candidate is not available"):
            self.worker.exchange("community-submit", earlier["stage_job_id"], self.handoff)

    def test_receipt_fence_is_checked_outside_the_public_authority_body(self):
        self.stage()
        client.reconcile_community(self.controller)
        self.observed_fence = self.publication_fence + 1
        with self.assertRaisesRegex(owner.Blocked, "candidate_serving_fence_changed"):
            self.worker.run(self.now, schedule=False)
        self.assertEqual(self.publications, 1)
        self.observed_fence = self.publication_fence
        self.assertEqual(self.worker.run(self.now, schedule=False)["state"], "live_verified")
        self.assertEqual(self.publications, 1)


if __name__ == "__main__":
    unittest.main()
