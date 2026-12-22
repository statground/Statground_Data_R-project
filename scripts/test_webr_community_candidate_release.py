from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from export_community_cdn import go_canonical_json_bytes
from owned_publication import Blocked, COMMUNITY_RELEASE_JOB, COMMUNITY_STAGE_JOB, Jobs, canonical, digest
from webr_community_candidate_release import release_artifacts, release_candidate
from webr_community_candidate_stage import candidate_artifacts, stage_candidate
from webr_owned_community_schedule import request_at


class CandidateReleaseTest(unittest.TestCase):
    def setUp(self):
        sandbox = TemporaryDirectory()
        self.addCleanup(sandbox.cleanup)
        self.jobs = Jobs(sandbox.name)
        self.key = b"k" * 32
        self.scope = "f" * 32
        self.commit = "c" * 40
        self.old = {"generation": "prior"}
        self.parent = digest(go_canonical_json_bytes(self.old))
        self.candidate = SimpleNamespace(generation="newer", previous_generation="prior", rows=[{"uuid": "new"}],
                                         source_sha256="d" * 64, withdrawal_revision=1,
                                         account_authority_revision=2, category_authority_revision=3)
        proof = Mock(generation_id="newer", row_count=1, visible_row_count=1, cdn_item_count=1,
                     cdn_identity_hash="a" * 64, withdrawal_revision=1, account_authority_revision=2,
                     category_authority_revision=3)
        proof.shared.return_value = ("exact", 1)
        self.publisher = Mock(endpoints=[SimpleNamespace(name=name) for name in ("s1r1", "s1r2", "s2r1", "s2r2")])
        self.publisher.client.query.return_value = [{"test_scope": self.scope}]
        self.publisher.evidence.return_value = proof
        loader = Mock(endpoints=self.publisher.endpoints, client=self.publisher.client, publisher=self.publisher)
        loader.load.return_value = proof
        now = datetime.fromisoformat("2026-12-23T02:07:01+09:00")
        stage = {**request_at(now, "b" * 40, COMMUNITY_STAGE_JOB),
                 **candidate_artifacts(self.candidate, self.parent, self.scope)}
        self.staged = stage_candidate(self.jobs, self.key, stage, self.parent, self.scope, self.candidate, loader)
        self.cdn = {"generation": "newer", "complete": True, "item_count": 1, "identity_hash": "a" * 64,
                    "content_hash": "9" * 64}
        self.path = Path(sandbox.name) / "proof.json"
        self.path.write_bytes(canonical(self.cdn))
        self.path.chmod(0o600)
        self.request = {**request_at(now, "b" * 40, COMMUNITY_RELEASE_JOB),
                        **release_artifacts(self.staged["receipt"], digest(self.path.read_bytes()), self.commit, self.parent)}
        self.publisher.preflight.return_value = (proof, self.cdn, Mock(authority=lambda: self.old))
        self.cdn_base = "https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@" + self.commit
        self.final_authority = {"generation": "newer", "cdn_base_url": self.cdn_base}
        self.publisher.latest_state.return_value = Mock(generation_id="newer", cdn_base_url=self.cdn_base,
            cdn_content_hash=self.cdn["content_hash"], fence_token=4, authority=lambda: self.final_authority)
        self.publisher.discover_readers.return_value = [
            Mock(phase="steady", admission_open=True, last_finalized_transition_id="transition",
                 serving_authority_sha256=digest(go_canonical_json_bytes(self.final_authority))) for _ in range(2)]
        self.publisher.publish.return_value = {"status": "released", "withdrawal_ack": True, "generation": "newer",
                                               "reader_count": 2, "transition_id": "transition", "pointer_id": "pointer",
                                               "fence_token": 4}
        self.inventory = SimpleNamespace(readers=("r1", "r2"))

    def release(self):
        return release_candidate(self.jobs, self.key, self.request, self.staged["job_id"], self.path,
                                 self.commit, self.inventory, self.publisher)

    def test_duplicate_release_only_reads_finalized_authority(self):
        first = self.release()
        self.assertEqual(first["state"], "live_verified")
        self.assertEqual(first, self.release())
        self.publisher.publish.assert_called_once_with("newer", self.path, self.cdn_base, self.inventory, 90,
                                                      expected_parent_sha256=self.parent)
        self.assertEqual(self.publisher.discover_readers.call_count, 2)

    def test_interrupted_publication_does_not_reacquire_the_lease(self):
        self.publisher.publish.side_effect = OSError("lost reply after apply")
        with self.assertRaises(OSError):
            self.release()
        self.assertEqual(self.release()["reason"], "community_candidate_release_outcome_requires_reconciliation")
        self.publisher.publish.assert_called_once()

    def test_persisted_apply_waits_for_finalized_reader_readback(self):
        self.publisher.discover_readers.return_value[0].admission_open = False
        with self.assertRaisesRegex(Blocked, "readers_differ"):
            self.release()
        self.publisher.discover_readers.return_value[0].admission_open = True
        self.assertEqual(self.release()["state"], "live_verified")
        self.publisher.publish.assert_called_once()

    def test_parent_drift_does_not_invoke_publication(self):
        proof, cdn, _ = self.publisher.preflight.return_value
        self.publisher.preflight.return_value = (proof, cdn, Mock(authority=lambda: {"generation": "changed"}))
        with self.assertRaisesRegex(Blocked, "preflight_differs"):
            self.release()
        self.publisher.publish.assert_not_called()


if __name__ == "__main__":
    unittest.main()
