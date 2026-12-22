from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from export_community_cdn import go_canonical_json_bytes
from owned_publication import Blocked, COMMUNITY_STAGE_JOB, Conflict, Jobs, canonical, digest, verify_receipt
from webr_community_candidate_stage import candidate_artifacts, stage_candidate, stage_scheduled_candidate
from webr_owned_community_schedule import PUBLISHER_PREFLIGHT_JOB, request_at, run_slot


class CandidateStageTest(unittest.TestCase):
    def setUp(self):
        self.key = b"k" * 32
        self.parent = "b" * 64
        self.scope = "c" * 32
        self.candidate = SimpleNamespace(
            rows=[{"uuid": "old"}, {"uuid": "new"}], generation="newer", previous_generation="prior",
            source_sha256="d" * 64, withdrawal_revision=30, account_authority_revision=40, category_authority_revision=41,
        )
        self.loader = Mock(endpoints=[SimpleNamespace(name=name) for name in ("s1r1", "s1r2", "s2r1", "s2r2")])
        self.loader.client.query.return_value = [{"test_scope": self.scope}]
        self.proof = Mock(generation_id="newer", row_count=2, visible_row_count=2, cdn_item_count=1,
                          cdn_identity_hash="e" * 64, withdrawal_revision=30, account_authority_revision=40,
                          category_authority_revision=41)
        self.proof.shared.return_value = ("complete", 2)
        self.loader.load.return_value = self.proof
        self.loader.publisher.evidence.return_value = self.proof
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.jobs = Jobs(scratch.name)

    def request(self, candidate, scope=None):
        now = datetime.fromisoformat("2026-12-23T02:07:01+09:00")
        return {**request_at(now, "a" * 40, COMMUNITY_STAGE_JOB),
                **candidate_artifacts(candidate, self.parent, scope or self.scope)}

    def run_stage(self, candidate, **options):
        scope = options.get("scope", self.scope)
        request = options.get("request", self.request(candidate, scope))
        return stage_candidate(self.jobs, self.key, request, self.parent, scope, candidate, self.loader)

    def test_same_request_rechecks_durable_proof_without_a_second_insert(self):
        first = self.run_stage(self.candidate)
        second = self.run_stage(self.candidate)
        self.assertEqual(first, second)
        self.assertEqual(verify_receipt(self.key, first["receipt"])["stage"], "test_verified")
        self.loader.load.assert_called_once_with(self.candidate)
        self.assertEqual(self.loader.publisher.evidence.call_count, 2)
        self.candidate.rows = [{"uuid": "changed"}, {"uuid": "new"}]
        with self.assertRaises(Conflict):
            self.run_stage(self.candidate)

    def test_uncertain_loader_outcome_never_repeats_the_insert(self):
        self.loader.load.side_effect = OSError("connection lost during insert")
        with self.assertRaises(OSError):
            self.run_stage(self.candidate)
        retry = self.run_stage(self.candidate)
        self.assertEqual(retry["state"], "blocked")
        self.assertEqual(retry["reason"], "community_candidate_load_outcome_requires_reconciliation")
        self.loader.load.assert_called_once_with(self.candidate)
        self.loader.publisher.evidence.assert_not_called()

    def test_wrong_test_scope_never_loads(self):
        with self.assertRaisesRegex(Blocked, "test_scope"):
            self.run_stage(self.candidate, scope="f" * 32)
        self.loader.load.assert_not_called()

    def test_changed_native_proof_is_refused_on_replay(self):
        self.run_stage(self.candidate)
        self.proof.shared.return_value = ("changed", 2)
        with self.assertRaisesRegex(Blocked, "readback_differs"):
            self.run_stage(self.candidate)
        self.loader.load.assert_called_once_with(self.candidate)


class NativeStageTest(unittest.TestCase):
    def setUp(self):
        self.key = b"k" * 32
        self.now = datetime.fromisoformat("2026-12-23T02:07:01+09:00")
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        workspace = Path(scratch.name)
        self.jobs = Jobs(workspace / "jobs")
        self.parent = {"generation": "2026-12-22 17:00:00.000001", "fence_token": 37}
        self.generation = "2026-12-22 17:07:01.000001"
        self.projection = {"generation": self.generation, "projection_sha256": "e" * 64}
        self.parent_sha = digest(go_canonical_json_bytes(self.parent))
        self.native = Mock(head="a" * 40, sql_head="b" * 40, workspace=workspace)
        self.native.current_parent.return_value = self.parent
        self.native.capture_public_rows.return_value = workspace / "candidate-public-rows.jsonl"
        self.native.load_candidate.side_effect = self.load
        preflight = run_slot(self.jobs, self.key, request_at(self.now, self.native.head, PUBLISHER_PREFLIGHT_JOB),
                             lambda: {"data_sha": self.native.head, "sql_sha": self.native.sql_head,
                                      "scope": "read_only", "publication_executed": False,
                                      "parent_generation": self.parent["generation"],
                                      "testgo_authority_sha256": self.parent_sha,
                                      "publisher_preflight": {"reader_count": 2,
                                                              "current_generation": self.parent["generation"]}})
        self.preflight = preflight["job_id"]

    def load(self, reserve, *, expected_parent):
        self.assertEqual(expected_parent, self.parent)
        reserve(self.generation)
        receipt = {"generation": self.generation, "previous_generation": self.parent["generation"],
                   "cdn_projection_sha256": self.projection["projection_sha256"]}
        (self.native.workspace / "candidate-cdn-projection.json").write_bytes(canonical(self.projection))
        self.native.capture_public_rows.return_value.write_bytes(b'{"uuid":"visible"}\n')
        return canonical(receipt), self.projection

    def stage(self, now=None):
        return stage_scheduled_candidate(self.jobs, self.key, now or self.now, self.preflight, self.native)

    def test_stage_binds_the_slot_and_seals_artifacts_without_reloading(self):
        first = self.stage()
        self.assertEqual(self.stage(), first)
        self.assertEqual(first["state"], "validated")
        self.assertEqual(first["request"]["target_environment"], "production")
        self.native.load_candidate.assert_called_once()
        proof = verify_receipt(self.key, first["receipt"])["evidence"]
        self.assertFalse(proof["publication_executed"])
        self.assertEqual(proof["parent_sha256"], self.parent_sha)
        self.native.capture_public_rows.return_value.write_bytes(b'{"uuid":"other"}\n')
        with self.assertRaisesRegex(Blocked, "artifacts_changed"):
            self.stage()

    def test_parent_drift_or_preflight_from_another_slot_refuses_before_loading(self):
        self.native.current_parent.return_value = {**self.parent, "fence_token": 38}
        with self.assertRaisesRegex(Blocked, "parent_or_workspace_differs"):
            self.stage()
        with self.assertRaisesRegex(Blocked, "preflight_differs"):
            self.stage(datetime.fromisoformat("2026-12-23T02:37:00+09:00"))
        self.native.load_candidate.assert_not_called()

    def test_uncertain_native_load_remains_in_reconciliation(self):
        def interrupted(reserve, **_):
            reserve(self.generation)
            raise OSError("lost the native loader response")

        self.native.load_candidate.side_effect = interrupted
        with self.assertRaises(OSError):
            self.stage()
        job = self.stage()
        self.assertEqual(job["state"], "blocked")
        self.assertEqual(job["reason"], "community_native_stage_outcome_requires_reconciliation")
        self.assertEqual(verify_receipt(self.key, job["receipt"])["evidence"]["generation"], self.generation)
        self.native.load_candidate.assert_called_once()


if __name__ == "__main__":
    unittest.main()
