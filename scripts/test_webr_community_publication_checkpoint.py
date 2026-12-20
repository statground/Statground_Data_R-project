from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, main

from webr_community_publication_checkpoint import CheckpointError, main as checkpoint, verify_preflight, verify_release


GENERATION = "2026-12-21 03:37:09.000001"
PARENT = {"generation": "2026-12-21 03:07:09.000001"}
UUID = "01234567-0123-4567-8123-456789abcdef"


class CheckpointTest(TestCase):
    def test_preflight_binds_candidate_and_current_generation(self):
        record = {"status": "preflight_pass", "generation": GENERATION,
                  "current_generation": PARENT["generation"], "reader_count": 2}
        self.assertEqual(2, verify_preflight(GENERATION, PARENT, record)["reader_count"])
        with self.assertRaisesRegex(CheckpointError, "preflight_parent_changed"):
            verify_preflight(GENERATION, PARENT, {**record, "current_generation": GENERATION})
        with self.assertRaisesRegex(CheckpointError, "reader_preflight_receipt"):
            verify_preflight(GENERATION, PARENT, {**record, "generation": PARENT["generation"]})

    def test_release_accepts_existing_receipt_and_requires_ids_for_first_release(self):
        release = {"status": "released", "generation": GENERATION, "reader_count": 2,
                   "fence_token": 12, "withdrawal_ack": True, "transition_id": UUID, "ack_uuid": UUID}
        with self.assertRaisesRegex(CheckpointError, "release_receipt_identity"):
            verify_release(GENERATION, release)
        self.assertEqual(12, verify_release(GENERATION, {**release, "marker_id": UUID, "pointer_id": UUID})["fence_token"])
        replay = {**release, "status": "already_released"}
        self.assertEqual(UUID, verify_release(GENERATION, replay)["transition_id"])
        with self.assertRaisesRegex(CheckpointError, "release_receipt"):
            verify_release(GENERATION, {**replay, "withdrawal_ack": False})

    def test_cli_has_bounded_output_for_invalid_or_extra_fields(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "release.json"
            argv = ["release", "--generation", GENERATION, "--receipt", str(path)]
            data = {"status": "already_released", "generation": GENERATION, "reader_count": 2,
                    "fence_token": 12, "withdrawal_ack": True, "transition_id": UUID, "ack_uuid": UUID,
                    "unexpected": "sensitive_fixture_value"}
            path.write_text(json.dumps(data))
            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(0, checkpoint(argv))
            self.assertNotIn(data["unexpected"], output.getvalue())
            path.write_text(json.dumps({**data, "fence_token": data["unexpected"]}))
            errors = StringIO()
            with redirect_stderr(errors):
                self.assertEqual(2, checkpoint(argv))
            self.assertEqual({"stage": "release", "result": "blocked", "reason": "release_receipt"},
                             json.loads(errors.getvalue()))


if __name__ == "__main__":
    main()
