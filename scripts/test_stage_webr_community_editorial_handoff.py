from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat, PublicFormat

from community_editorial_handoff import TRANSFER_FILE, TRANSFER_SELECTION_SCHEMA, read_handoff, read_signed_transfer
from community_locale_cdn import qualified_documents
from materialize_community_publication_runtime import write_owner_only
from owned_publication import Blocked, canonical, digest, strict_json
from qualify_webr_community_locales import CANDIDATE_SCHEMA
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
            candidate = {"schema": CANDIDATE_SCHEMA, "expected_community_authority": PARENT,
                         "test_community_authority": "c" * 64, "editorial_source_revision": "d" * 40,
                         "articles": [{"fixture": "locales"}] if kind == "locales" else [],
                         "covers": [{"fixture": "covers"}] if kind == "covers" else []}
            settings = {"state": str(self.root), "selection": "r-community/queue/fixture.json",
                        "candidate": str(self.root / f"{kind}-original.json"), "test_job_id": "b" * 64}
            self.checked[kind] = settings, SimpleNamespace(
                candidate=candidate, candidate_bytes=canonical(candidate),
                artifact=SimpleNamespace(zip_sha256="e" * 64, manifest_sha256="f" * 64),
                request={"commit_sha": "d" * 40}, approval={"tools_commit": "1" * 40},
                test_readback={"generation": "c" * 64},
            )

    def transfer(self, inputs=None, *, test_authority=None):
        key = Ed25519PrivateKey.generate()
        signer = self.root / "fixture-signer"
        receiver = self.root / "receiver"
        receiver.mkdir(mode=0o700)
        public_key = receiver / "trusted-key"
        write_owner_only(signer, key.private_bytes(Encoding.Raw, PrivateFormat.Raw, NoEncryption()))
        write_owner_only(public_key, key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw))
        with patch.object(stage, "checked_input", side_effect=lambda kind, path: self.checked[kind]):
            first = stage.stage_signed_transfer(self.outbox, inputs or self.inputs, signer, test_authority=test_authority)
            second = stage.stage_signed_transfer(self.outbox, inputs or self.inputs, signer, test_authority=test_authority)
        delivered = receiver / "outbox" / first["packet_id"]
        shutil.copytree(Path(first["packet"]), delivered)
        return first, second, delivered, public_key

    def test_signed_transfer_reuses_packet_and_needs_only_receiver_public_key(self):
        first, second, delivered, public_key = self.transfer()
        self.assertTrue(first["created"])
        self.assertEqual(first, {**second, "created": True})
        self.assertEqual({path.name for path in delivered.iterdir()},
                         {TRANSFER_FILE, "locales-candidate.json", "covers-candidate.json"})
        with patch.object(stage, "checked_input", side_effect=AssertionError("TEST state accessed")):
            manifest, candidates, receipt = read_signed_transfer(delivered, public_key, PARENT)
        self.assertEqual(first["receipt_sha256"], receipt)
        self.assertEqual(candidates, {kind: checked[1].candidate_bytes for kind, checked in self.checked.items()})
        self.assertEqual(manifest["inputs"]["locales"]["artifact_sha256"], "e" * 64)
        self.assertNotIn(str(self.root).encode(), (delivered / TRANSFER_FILE).read_bytes())

    def test_refresh_preserves_original_review_and_reuses_test_readback(self):
        authority = "5" * 64
        selection = {"community_uuids": [], "existing_workshop_cover_ids": ["rconf-user-2004"]}
        inputs = {"covers": self.inputs["covers"]}
        _, original = self.checked["covers"]
        original.approval["repository_path"] = str(self.root)
        original.request["content_ids"] = selection["existing_workshop_cover_ids"]
        original.candidate["test_article_locale_sha256"] = {}
        original.candidate_bytes = canonical(original.candidate)
        original.test_readback.update(scope="live-test", ids=original.request["content_ids"],
                                      checks=["detail", "covers"], article_locale_sha256={})
        observed = {k: v for k, v in {**original.test_readback, "generation": authority}.items() if k != "scope"}
        with (patch.object(stage, "source_file", return_value=canonical(selection)),
              patch.object(stage, "verify_community_selection", return_value=observed) as check):
            first, second, delivered, public_key = self.transfer(inputs, test_authority=authority)
        check.assert_called_once_with(self.root, "d" * 40, "1" * 40, selection, {},
                                      ["rconf-user-2004"], selected_only=True)
        manifest, candidates, _ = read_signed_transfer(delivered, public_key, PARENT)
        self.assertTrue(first["created"])
        self.assertFalse(second["created"])
        self.assertEqual(manifest["inputs"]["covers"]["test_authority"], authority)
        self.assertEqual(manifest["inputs"]["covers"]["test_job_id"], "b" * 64)
        self.assertEqual(manifest["inputs"]["covers"]["artifact_sha256"], "e" * 64)
        self.assertEqual(strict_json(candidates["covers"]), {**original.candidate, "test_community_authority": authority})
        self.assertEqual(original.test_readback["generation"], "c" * 64)

    def test_refresh_refuses_different_test_selection_on_expected_authority(self):
        authority = "5" * 64
        settings, original = self.checked["covers"]
        original.approval["repository_path"] = str(self.root)
        original.request["content_ids"] = ["rconf-user-2004"]
        original.candidate["test_article_locale_sha256"] = {}
        original.test_readback.update(scope="live-test", ids=original.request["content_ids"], article_locale_sha256={})
        with (patch.object(stage, "source_file", return_value=b"{}"),
              patch.object(stage, "verify_community_selection",
                           return_value={"generation": authority, "ids": ["different"], "article_locale_sha256": {}})):
            with self.assertRaisesRegex(Blocked, "testgo_readback_changed"):
                stage.verify_refreshed_test_authority(settings, original, authority)

    def test_signed_transfer_refuses_stale_parent_setup_and_changed_candidate(self):
        _, _, delivered, public_key = self.transfer()
        with self.assertRaisesRegex(Blocked, "transfer_parent_changed"):
            read_signed_transfer(delivered, public_key, "2" * 64)
        with self.assertRaisesRegex(Blocked, "transfer_signature"):
            read_signed_transfer(delivered, delivered / TRANSFER_FILE, PARENT)
        (delivered / "locales-candidate.json").write_bytes(b'{"changed":true}')
        with self.assertRaisesRegex(Blocked, "transfer_candidate_digest"):
            read_signed_transfer(delivered, public_key, PARENT)

    def test_signed_transfer_refuses_wrong_signer_and_changed_receipt(self):
        _, _, delivered, public_key = self.transfer()
        other = Ed25519PrivateKey.generate().public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        with self.assertRaisesRegex(Blocked, "transfer_signature"):
            wrong_key = public_key.with_name("wrong-key")
            write_owner_only(wrong_key, other)
            read_signed_transfer(delivered, wrong_key, PARENT)
        receipt_path = delivered / TRANSFER_FILE
        receipt = strict_json(receipt_path.read_bytes())
        receipt["manifest"]["inputs"]["locales"]["test_job_id"] = "3" * 64
        receipt_path.write_bytes(canonical(receipt))
        with self.assertRaisesRegex(Blocked, "transfer_signature"):
            read_signed_transfer(delivered, public_key, PARENT)

    def test_signed_transfer_refuses_to_reuse_test_receipt_signing_key(self):
        receipt_key = self.root / "receipt.key"
        write_owner_only(receipt_key, b"o" * 32)
        with patch.object(stage, "checked_input", side_effect=lambda kind, path: self.checked[kind]):
            with self.assertRaisesRegex(Blocked, "transfer_signer_scope"):
                stage.stage_signed_transfer(self.outbox, self.inputs, receipt_key)
        self.assertEqual(list(self.outbox.iterdir()), [])

    def test_signed_selection_keeps_existing_handoff_gate_and_proves_fresh_testgo_authority(self):
        _, reviewed = self.checked["covers"]
        review = {"commit_sha": "2" * 40, "job_id": "3" * 64, "artifact_sha256": "4" * 64}
        selection = {"community_uuids": [], "existing_workshop_cover_ids": ["rconf-user-2004"],
                     "excluded_unverified_community_uuids": [], "owner_review": review,
                     "review_commit": review["commit_sha"], "review_artifact_id": "owner:" + review["job_id"],
                     "scope": "TEST only; validated content selection for the owner publisher, not a native deployment trigger or acknowledgment"}
        raw = canonical(selection)
        reviewed.candidate.update(owner_review=review, review_commit=review["commit_sha"],
                                  review_artifact_id=selection["review_artifact_id"], selection_sha256=digest(raw),
                                  covers=[{"slug": "rconf-user-2004"}], test_article_locale_sha256={})
        reviewed.candidate_bytes = canonical(reviewed.candidate)
        first, _, delivered, incoming_key = self.transfer({"covers": self.inputs["covers"]})
        root = delivered.parent.parent
        write_owner_only(root / "transfer-public-key", incoming_key.read_bytes())
        (root / "source").mkdir(mode=0o700)
        config = root / "editorial-handoff.json"
        write_owner_only(config, canonical({"schema": TRANSFER_SELECTION_SCHEMA, "packet_id": first["packet_id"],
                                           "receipt_sha256": first["receipt_sha256"]}))
        with (patch("owned_publication_workers.exact_repo"), patch("owned_publication_workers.git"),
              patch("owned_publication_workers.source_file", return_value=raw),
              patch("owned_publication_workers.verify_community_selection", return_value={"generation": "c" * 64}) as check):
            accepted, report = read_handoff(config, PARENT)
            self.assertEqual(report["editorial_handoff_status"], "selected")
            self.assertEqual(report["editorial_transfer_receipt_sha256"], first["receipt_sha256"])
            accepted["covers"].verify_testgo()
            check.assert_called_once_with(root / "source", "d" * 40, "1" * 40, selection, {},
                                          ["rconf-user-2004"], selected_only=True)
            check.return_value = {"generation": "5" * 64}
            with self.assertRaisesRegex(Blocked, "transfer_testgo_authority_changed"):
                accepted["covers"].verify_testgo()
        self.assertEqual(read_handoff(config, "6" * 64)[0], {})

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
