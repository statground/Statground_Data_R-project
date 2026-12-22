import json
from datetime import datetime
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from owned_publication import Blocked, Conflict, Jobs, RequestError, canonical, digest, normalize, verify_receipt
from webr_owned_community_schedule import (PROOF_FIELDS, PUBLISHER_PREFLIGHT_JOB, SOURCE_PLAN_JOB, candidate_source_plan,
                                           native_readback, published_proof, publisher_preflight, read_testgo, request_at,
                                           run_slot)


COMMIT = "a" * 40
KEY = b"k" * 32


class Response(BytesIO):
    status = 200

    def __init__(self, body, url, headers):
        super().__init__(json.dumps(body).encode())
        self.url = url
        self.headers = headers

    def geturl(self):
        return self.url


class ScheduleTest(unittest.TestCase):
    def test_slots_use_the_existing_minute_and_local_date(self):
        for time, expected in (("2026-12-22T15:07:00+09:00", "2026-12-22T15:07:00+09:00"),
                               ("2026-12-22T15:36:59+09:00", "2026-12-22T15:07:00+09:00"),
                               ("2026-12-22T15:37:00+09:00", "2026-12-22T15:37:00+09:00"),
                               ("2026-12-22T00:06:00+09:00", "2026-12-21T23:37:00+09:00")):
            request = request_at(datetime.fromisoformat(time), COMMIT)
            self.assertEqual(normalize(request)["run_key"], expected)
        with self.assertRaisesRegex(RequestError, "unregistered_schedule"):
            normalize(dict(request, run_key="2026-12-21T23:38:00+09:00"))
        with self.assertRaisesRegex(RequestError, "invalid_community_generation_slot_identity"):
            normalize(dict(request, idempotency_key="another-idempotency-key"))

    def test_same_slot_returns_the_same_signed_receipt(self):
        with TemporaryDirectory() as state:
            jobs = Jobs(state)
            request = request_at(datetime.fromisoformat("2026-12-22T15:40:00+09:00"), COMMIT)
            inspection = Mock(return_value={"publication_executed": False})
            first = run_slot(jobs, KEY, request, inspection)
            second = run_slot(jobs, KEY, request, inspection)
            self.assertEqual(first, second)
            self.assertEqual(verify_receipt(KEY, second["receipt"])["stage"], "test_verified")
            self.assertEqual(jobs.pending(), [])
            inspection.assert_called_once()
            with self.assertRaises(Conflict):
                run_slot(jobs, KEY, dict(request, commit_sha="b" * 40), inspection)

    def test_failed_qualification_has_no_verified_receipt_and_is_not_repeated(self):
        with TemporaryDirectory() as state:
            jobs = Jobs(state)
            request = request_at(datetime.fromisoformat("2026-12-22T15:40:00+09:00"), COMMIT)
            inspection = Mock(side_effect=Blocked("community_schedule_parent_changed"))
            first = run_slot(jobs, KEY, request, inspection)
            self.assertEqual(first["state"], "blocked")
            self.assertIsNone(first["receipt"])
            self.assertEqual(first, run_slot(jobs, KEY, request, inspection))
            inspection.assert_called_once()

    def test_cdn_proof_requires_the_exact_immutable_generation(self):
        base = "https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@" + COMMIT
        proof = dict.fromkeys(PROOF_FIELDS, 2)
        proof.update(schema="web-r.community.generation-proof.v2", complete=True,
                     generation="current", identity_hash="a" * 64, content_hash="b" * 64)
        parent = {target: proof[source] for source, target in PROOF_FIELDS.items()}
        parent.update(cdn_base_url=base)
        headers = {"x-jsd-version": COMMIT, "x-jsd-version-type": "commit"}
        opener = Mock()
        opener.open.side_effect = lambda request, **_: Response(proof, request.full_url, headers)
        self.assertEqual(published_proof(opener, parent)[0], COMMIT)
        with self.assertRaisesRegex(Blocked, "community_schedule_cdn_proof_changed"):
            published_proof(opener, dict(parent, generation="new"))
        headers["x-jsd-version-type"] = "branch"
        with self.assertRaisesRegex(Blocked, "community_schedule_cdn_pin"):
            published_proof(opener, parent)

    def test_testgo_needs_a_complete_response_with_real_rows(self):
        opener = Mock()
        data = {"list": {"1": {"url": "/community/read/048d97d6-eabd-5778-9f3b-71576a9d8d4a/"}}}
        headers = {"X-WebR-Publication-Phase-Community": "steady", "X-WebR-Publication-Authority-Community": "a" * 64}
        opener.open.side_effect = lambda request, **_: Response(data, request.full_url, headers)
        self.assertEqual(read_testgo(opener), "a" * 64)
        data["partial"] = True
        with self.assertRaisesRegex(Blocked, "community_schedule_testgo_listing"):
            read_testgo(opener)

    def test_source_plan_reuses_the_real_loader_preflight_and_does_not_load(self):
        request = request_at(datetime.fromisoformat("2026-12-22T15:40:00+09:00"), COMMIT, SOURCE_PLAN_JOB)
        self.assertEqual(normalize(request)["idempotency_key"], "community-generation-prepare:20261222T1537")
        native = Mock(sql=Path("/owner/sql"), client="/owner/client", endpoints=["--endpoint", "s1r1=private"])
        native.now.return_value = "candidate"
        outcome = {"status": "preflight_pass", "generation": "candidate", "previous_generation": "current",
                   "row_count": 21, "source_sha256": "c" * 64}
        native.execute.return_value = json.dumps(outcome).encode()
        result = candidate_source_plan(native, "current")
        self.assertIs(result["candidate_loaded"], False)
        self.assertEqual(result["source_rows"], 21)
        native.execute.assert_called_once_with(
            Path("/owner/sql/webr_community_generation_loader.py"),
            ["preflight", "--generation", "candidate", "--clickhouse-client", "/owner/client", "--endpoint", "s1r1=private"],
            "community_schedule_source_plan", 100,
        )
        with self.assertRaisesRegex(Blocked, "community_schedule_source_plan_changed"):
            candidate_source_plan(native, "changed")

    @patch("webr_owned_community_schedule.os.chown")
    @patch("webr_owned_community_schedule.read_testgo")
    @patch("webr_owned_community_schedule.published_proof", return_value=(COMMIT, b"exact proof"))
    def test_revalidates_the_owner_input_after_public_readback(self, cdn, read_test, chown):
        parent = {"generation": "current"}
        read_test.return_value = digest(canonical(parent))
        with TemporaryDirectory() as state:
            worker = Mock(ROOT=Path(state), RUNNER=(0, 0))
            (worker.ROOT / "jobs").mkdir()

            def configure_native(config, work):
                native = worker.Native.return_value
                native.runtime = work / "runtime"
                native.runtime.mkdir()
                native.client = "/owner/client"
                native.source = Path("/owner/source")
                native.repo_sql = Path("/owner/sql")
                native.execute.return_value = canonical(parent)
                native.materialize.side_effect = [None, Blocked("owner_input_changed")]
                return native

            worker.Native.side_effect = configure_native
            with self.assertRaisesRegex(Blocked, "owner_input_changed"):
                native_readback(worker, {})
            self.assertEqual(worker.Native.return_value.materialize.call_count, 2)
            self.assertEqual(worker.Native.return_value.execute.call_count, 2)

    def test_publisher_preflight_binds_exact_candidate_and_parent_without_activating_either(self):
        run_at = datetime.fromisoformat("2026-12-22T15:40:00+09:00")
        request = request_at(run_at, COMMIT, PUBLISHER_PREFLIGHT_JOB)
        self.assertEqual(normalize(request)["idempotency_key"], "community-generation-publisher-preflight:20261222T1537")
        native = Mock(sql=Path("/owner/sql"), runtime=Path("/owner/runtime"), client="/owner/client",
                      endpoints=["--endpoint", "s1r1=private"])
        outcome = {"status": "preflight_pass", "generation": "candidate", "current_generation": "current",
                   "reader_count": 2, "current_fence_token": 63, "row_count": 80, "visible_row_count": 24,
                   "reader_inventory_sha256": "c" * 64, "orphan_bootstrap_ready": False}
        native.execute.return_value = canonical(outcome)
        base = "https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@" + COMMIT
        proof = Path("/owner/generation-proof.json")
        result = publisher_preflight(native, "candidate", base, proof, "current")
        self.assertEqual(result["generation"], "candidate")
        self.assertEqual(result["current_fence_token"], 63)
        native.execute.assert_called_once_with(
            Path("/owner/sql/webr_community_generation_publisher.py"),
            ["preflight", "--generation", "candidate", "--cdn-proof", str(proof), "--cdn-base-url", base,
             "--reader-inventory", "/owner/runtime/reader-inventory.json", "--clickhouse-client", "/owner/client",
             "--endpoint", "s1r1=private"],
            "community_schedule_publisher_preflight", 120,
        )
        for drift in ({"current_generation": "moved"}, {"reader_count": 1}, {"orphan_bootstrap_ready": True}):
            with self.subTest(drift=drift):
                native.execute.return_value = canonical(outcome | drift)
                with self.assertRaisesRegex(Blocked, "community_schedule_publisher_preflight_changed"):
                    publisher_preflight(native, "candidate", base, proof, "current")


if __name__ == "__main__":
    unittest.main()
