from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from community_editorial_handoff import read_handoff
from community_locale_cdn import qualified_documents
from materialize_community_publication_runtime import write_owner_only
from owned_publication import Blocked, canonical, digest, strict_json
from qualify_webr_workshop_covers import qualify as qualify_covers
import stage_webr_community_editorial_handoff as stage


PARENT = "a" * 64


class StageEditorialHandoffTests(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.outbox = self.root / "outbox"
        self.outbox.mkdir(mode=0o700)
        self.inputs = {kind: self.root / f"{kind}.json" for kind in ("locales", "covers")}
        self.checked = {}
        for kind in self.inputs:
            candidate = {"expected_community_authority": PARENT, "fixture": kind}
            settings = {"state": str(self.root), "selection": "r-community/queue/fixture.json",
                        "candidate": str(self.root / f"{kind}-original.json"), "test_job_id": "b" * 64}
            self.checked[kind] = settings, SimpleNamespace(candidate=candidate, candidate_bytes=canonical(candidate))

    def test_same_inputs_reuse_one_immutable_packet_and_normal_publisher_reads_it(self):
        with patch.object(stage, "checked_input", side_effect=lambda kind, path: self.checked[kind]):
            first = stage.stage(self.outbox, self.inputs)
            second = stage.stage(self.outbox, self.inputs)
        self.assertTrue(first["created"])
        self.assertFalse(second["created"])
        self.assertEqual(first, {**second, "created": True})
        self.assertEqual([p.name for p in self.outbox.iterdir() if p.is_dir()], [first["packet_id"]])
        selected = self.root / "editorial-handoff.json"
        write_owner_only(selected, Path(first["packet_selection"]).read_bytes())
        settings, report = read_handoff(selected, PARENT)
        self.assertEqual(set(settings), set(self.inputs))
        self.assertEqual(report["editorial_handoff_status"], "selected")
        for kind in self.inputs:
            body = Path(settings[kind]["candidate"]).read_bytes()
            self.assertEqual(body, self.checked[kind][1].candidate_bytes)
            self.assertEqual(report["editorial_packet_candidate_sha256"][kind], digest(body))
        self.assertEqual(read_handoff(selected, "c" * 64)[0], {})
        replica = self.root / "replica"
        replica.mkdir(mode=0o700)
        copied = replica / "outbox" / first["packet_id"]
        shutil.copytree(Path(first["handoff"]).parent, copied)
        copied_selection = replica / "editorial-handoff.json"
        write_owner_only(copied_selection, selected.read_bytes())
        copied_settings, copied_report = read_handoff(copied_selection, PARENT)
        self.assertEqual(copied_report, report)
        for kind in self.inputs:
            self.assertEqual(Path(copied_settings[kind]["candidate"]).parent, copied)

    def test_different_public_parents_never_produce_a_packet(self):
        self.checked["covers"][1].candidate["expected_community_authority"] = "c" * 64
        with patch.object(stage, "checked_input", side_effect=lambda kind, path: self.checked[kind]):
            with self.assertRaisesRegex(Blocked, "packet_parent_changed"):
                stage.stage(self.outbox, self.inputs)
        self.assertEqual(list(self.outbox.iterdir()), [])

    def test_changed_packet_is_refused_instead_of_overwritten(self):
        with patch.object(stage, "checked_input", side_effect=lambda kind, path: self.checked[kind]):
            first = stage.stage(self.outbox, self.inputs)
            path = Path(first["handoff"])
            changed = {**strict_json(path.read_bytes()), "expected_community_authority": "d" * 64}
            path.write_bytes(canonical(changed))
            with self.assertRaisesRegex(Blocked, "packet_conflict"):
                stage.stage(self.outbox, self.inputs)
            self.assertEqual(strict_json(path.read_bytes()), changed)
        active = self.root / "editorial-handoff.json"
        write_owner_only(active, Path(first["packet_selection"]).read_bytes())
        with self.assertRaisesRegex(Blocked, "packet_handoff_digest"):
            read_handoff(active, PARENT)

    def test_candidate_hash_mismatch_stops_before_testgo_readback(self):
        candidate = self.root / "tampered-candidate.json"
        write_owner_only(candidate, b'{"changed":true}')
        settings = {"state": str(self.root), "candidate": str(candidate),
                    "selection": "r-community/queue/fixture.json", "test_job_id": "b" * 64}
        with (patch("community_locale_cdn.qualify") as locale_check,
              patch("qualify_webr_workshop_covers.receipt_artifact") as cover_check):
            with self.assertRaisesRegex(Blocked, "packet_candidate_digest"):
                qualified_documents({**settings, "archive_root": str(self.root)}, {},
                                    expected_candidate_sha256="c" * 64)
            with self.assertRaisesRegex(Blocked, "packet_candidate_digest"):
                qualify_covers(settings, expected_candidate_sha256="c" * 64)
        locale_check.assert_not_called()
        cover_check.assert_not_called()


if __name__ == "__main__":
    unittest.main()
