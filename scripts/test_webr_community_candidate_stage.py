from datetime import datetime
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from owned_publication import Blocked, COMMUNITY_STAGE_JOB, Conflict, Jobs, verify_receipt
from webr_community_candidate_stage import candidate_artifacts, stage_candidate
from webr_owned_community_schedule import request_at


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


if __name__ == "__main__":
    unittest.main()
