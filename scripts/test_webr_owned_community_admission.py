from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
from unittest import TestCase, main
from unittest.mock import Mock

from owned_publication import Blocked, Conflict, Jobs, RequestError, normalize, verify_receipt
from webr_community_publication_fallback import ReaderQualificationError
from webr_owned_community_admission import active_slot, admit, captured_candidate, request_for


SOURCE = "a" * 40
KEY = b"s" * 32
PROOF = {"scope": "native-read-only", "parent_authority_sha256": "b" * 64}


class NativeAdmissionTest(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.jobs = Jobs(Path(directory.name), native_admission=True)
        self.slot = datetime.fromisoformat("2026-12-20T18:07:00+09:00")

    def test_slot_rolls_back_across_midnight_and_has_two_starts(self):
        midnight = datetime.fromisoformat("2026-12-21T00:02:01+09:00")
        self.assertEqual("2026-12-20T23:37:00+09:00", active_slot(midnight).isoformat())
        self.assertEqual(self.slot, active_slot(datetime.fromisoformat("2026-12-20T09:08:04+00:00")))

    def test_only_the_owner_store_accepts_this_request(self):
        request = request_for(SOURCE, self.slot)
        with self.assertRaises(RequestError):
            normalize(request)
        with self.assertRaises(RequestError):
            normalize({**request, "idempotency_key": "incorrect-slot"}, native_admission=True)

    def test_two_submitters_and_later_replay_use_one_read_and_receipt(self):
        entered, finish = Event(), Event()

        def observed():
            entered.set()
            self.assertTrue(finish.wait(5))
            return PROOF

        read = Mock(side_effect=observed)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(admit, self.jobs, KEY, SOURCE, self.slot, self.slot, read)
            self.assertTrue(entered.wait(5))
            try:
                running, created = admit(self.jobs, KEY, SOURCE, self.slot, self.slot, read)
                self.assertFalse(created)
                self.assertEqual("running", running["state"])
            finally:
                finish.set()
            successful, created = first.result(timeout=5)
        self.assertTrue(created)
        later = datetime.fromisoformat("2026-12-20T18:37:00+09:00")
        saved, created = admit(self.jobs, KEY, SOURCE, self.slot, later, read)
        self.assertFalse(created)
        self.assertEqual(successful, saved)
        self.assertEqual("test_verified", saved["state"])
        self.assertEqual(PROOF, verify_receipt(KEY, saved["receipt"])["evidence"])
        read.assert_called_once()
        with self.assertRaises(Conflict):
            admit(self.jobs, KEY, "c" * 40, self.slot, self.slot, read)

    def test_stale_slot_or_stale_reader_proof_cannot_be_retried_as_a_new_job(self):
        read = Mock(side_effect=ReaderQualificationError("qualified_reader_epoch_changed"))
        later = datetime.fromisoformat("2026-12-20T18:37:00+09:00")
        with self.assertRaises(RequestError):
            admit(self.jobs, KEY, SOURCE, self.slot, later, read)
        result, _ = admit(self.jobs, KEY, SOURCE, self.slot, self.slot, read)
        self.assertEqual("blocked", result["state"])
        self.assertEqual("qualified_reader_epoch_changed", result["reason"])
        self.assertEqual((result, False), admit(self.jobs, KEY, SOURCE, self.slot, self.slot, read))
        read.assert_called_once()

    def test_candidate_admission_reads_once_and_never_calls_loader_write(self):
        loader = Mock()
        loader.publisher.database_now.return_value = self.slot
        generation = "2026-12-20 09:07:00.000000"
        publisher = SimpleNamespace(format_time=lambda _: generation)
        loader.candidate.return_value = SimpleNamespace(
            generation=generation, previous_generation="previous", rows=({"identity": "post"},),
            source_sha256="d" * 64, dimension=SimpleNamespace(refresh_batch="batch"),
        )
        sql = SimpleNamespace(Loader=Mock(return_value=loader),
                              candidate_public_breakdown=Mock(return_value={"counts": {"visible": 1, "cdn_visible": 1}}))
        check = Mock(side_effect=lambda: {**PROOF, "candidate_plan": captured_candidate(
            sql, publisher, "client", ("endpoints",), {"generation": "previous"})[2]})
        planned, _ = admit(self.jobs, KEY, SOURCE, self.slot, self.slot, check)
        self.assertEqual((planned, False), admit(self.jobs, KEY, SOURCE, self.slot, self.slot, check))
        evidence = verify_receipt(KEY, planned["receipt"])["evidence"]
        self.assertEqual(generation, evidence["candidate_plan"]["generation"])
        self.assertEqual(1, evidence["candidate_plan"]["cdn_item_count"])
        loader.candidate.assert_called_once_with(generation)
        loader.load.assert_not_called()
        with self.assertRaisesRegex(Blocked, "candidate_parent_changed"):
            captured_candidate(sql, publisher, "client", ("endpoints",), {"generation": "changed"})
        loader.load.assert_not_called()


if __name__ == "__main__":
    main()
