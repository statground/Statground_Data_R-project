import contextlib
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import yaml

import community_editorial_handoff as handoffs
from materialize_community_publication_runtime import write_owner_only
from owned_publication import Blocked, canonical, digest
import verify_community_editorial_release as postflight


TRANSITION = "9085370d-490a-2b4e-da0e-81d7dd2fc836"
ACK = "b494a6e0-2428-241f-060a-d1bb814646d3"
GENERATION = "2026-12-16 00:00:00.000001"
BATCH = {"source_commit": "a" * 40, "locale_hashes": {}}
READER = {"community_authority": "c" * 64, "verified_cover_ids": ["rconf-user-2004"]}
PROOF = {"readers": dict.fromkeys(postflight.PUBLIC_ORIGINS, READER)}


class EditorialReleaseTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.runtime = root / "runtime"
        self.runtime.mkdir(mode=0o700)
        self.editorial = root / "editorial-state"
        self.editorial.mkdir(mode=0o700)
        self.handoff = self.editorial / "editorial-handoff.json"
        self.journal = self.editorial / "editorial-readbacks"
        self.plan = {"schema": postflight.SCHEMA, "generation": GENERATION, "cdn_commit": "d" * 40,
                     "verifier_commit": postflight.VERIFIER_COMMIT, "batches": {"covers": BATCH}}
        self.receipt = {"status": "released", "generation": GENERATION, "transition_id": TRANSITION,
                        "ack_uuid": ACK, "marker_id": TRANSITION, "pointer_id": ACK, "withdrawal_ack": True,
                        "reader_count": 3, "fence_token": 9}

    def record(self, name, data):
        write_owner_only(self.runtime / name, canonical(data))

    def selected(self):
        self.plan["journal"] = postflight.journal_identity(self.journal, create=True)
        self.record("community-export.json", {"editorial_handoff_status": "selected"})
        self.record("community-cdn-verified.json", {"status": "verified", "generation": GENERATION,
                                                      "commit_sha": self.plan["cdn_commit"]})
        self.record(postflight.PLAN, self.plan)
        self.record("community-publish-receipt.json", self.receipt)

    def test_unselected_generations_do_not_access_owner_inputs_or_journal(self):
        self.record("community-export.json", {"editorial_handoff_status": "parent_changed"})
        with patch.object(postflight, "read_handoff") as handoff:
            self.assertEqual(postflight.prepare(self.runtime, self.handoff), {"status": "not_selected"})
        handoff.assert_not_called()
        self.assertEqual(postflight.released(self.runtime, self.journal), {"status": "not_selected"})
        self.assertFalse(self.journal.exists())

    def signed_prepared(self):
        source = self.editorial / "source"
        selection = {"community_uuids": [], "existing_workshop_cover_ids": ["rconf-user-2004"]}
        signed = handoffs.SignedEditorialInput(
            source, {"test_job_id": "1" * 64, "candidate_sha256": "2" * 64, "source_commit": "a" * 40},
            selection, {"test_article_locale_sha256": {}},
        )
        provenance = {"editorial_handoff_status": "selected", "editorial_handoff_sha256": "b" * 64,
                      "editorial_transfer_receipt_sha256": "4" * 64,
                      "editorial_packet_candidate_sha256": {"covers": "2" * 64}}
        parent = {"generation": "2026-12-15 00:00:00.000001"}
        parent_authority = digest(postflight.go_canonical_json_bytes(parent))
        self.record("locale-parent.json", parent)
        proof = {"generation": GENERATION, "complete": True, "item_count": 3,
                 "identity_hash": "8" * 64, "content_hash": "c" * 64}
        self.record("generation-proof.json", proof)
        export = {**provenance, "generation": GENERATION, "locale_parent_authority": parent_authority,
                  "locale_parent_generation": parent["generation"], "generation_complete": True, "generation_item_count": 3,
                  "generation_identity_hash": proof["identity_hash"], "generation_content_hash": proof["content_hash"],
                  "workshop_cover_test_job_id": "1" * 64, "workshop_cover_candidate_sha256": "2" * 64}
        self.record("community-export.json", export)
        self.record("community-cdn-verified.json", {"status": "verified", "generation": GENERATION,
                                                    "workshop_complete": True, "commit_sha": "d" * 40,
                                                    "item_count": 3, "proof_sha256": digest(canonical(proof))})
        with (patch.object(postflight, "receipt_artifact", side_effect=AssertionError("TEST state used")),
              patch.object(postflight, "exact_repo") as checked,
              patch.object(postflight, "read_handoff", return_value=({"covers": signed}, provenance))):
            self.assertEqual(postflight.prepare(self.runtime, self.handoff), {"status": "prepared", "batches": ["covers"]})
            checked.assert_called_once_with(source, postflight.REPOSITORY, postflight.VERIFIER_COMMIT)
        return signed, export

    def test_signed_transfer_uses_the_same_release_journal_with_no_test_state(self):
        signed, export = self.signed_prepared()
        with self.assertRaisesRegex(Blocked, "export_job"):
            postflight.prepare_batch("covers", signed, {**export, "workshop_cover_candidate_sha256": "5" * 64})
        plan, _ = postflight.read_record(self.runtime / postflight.PLAN)
        self.assertEqual(plan["journal"], postflight.journal_identity(self.journal))
        self.assertEqual(plan["batches"]["covers"], {**BATCH, "repo": str(signed.repo), "selection": signed.selection})

    def native_prelease(self):
        return postflight.prelease(self.runtime, "a" * 40, self.runtime, self.runtime / "generation-proof.json",
                                   self.runtime / "client-package.tgz")

    def test_native_preflight_binds_staging_plan_and_reuses_identical_receipt(self):
        _, export = self.signed_prepared()
        with (patch.object(postflight, "native_preflight", return_value={"status": "preflight_pass"}) as check,
              patch.object(postflight, "require_live_locale_parent") as public):
            result = self.native_prelease()
            self.assertEqual(self.native_prelease(), result)
        persisted, _ = postflight.read_record(self.runtime / postflight.PRELEASE)
        self.assertEqual(persisted, result)
        self.assertEqual(result["schema"], postflight.PRELEASE_SCHEMA)
        self.assertEqual(result["postflight_plan_sha256"], postflight.read_record(self.runtime / postflight.PLAN)[1])
        self.assertEqual(check.call_args.args[0].generation, GENERATION)
        self.assertEqual(check.call_args.args[0].cdn_commit, "d" * 40)
        self.assertEqual(public.call_args.args, (export["locale_parent_authority"],))

    def test_native_preflight_refuses_replaced_cdn_proof_before_reader_access(self):
        self.signed_prepared()
        proof_path = self.runtime / "generation-proof.json"
        proof_path.write_bytes(proof_path.read_bytes() + b"\n")
        with patch.object(postflight, "native_preflight") as check:
            with self.assertRaisesRegex(Blocked, "prelease_proof_changed"):
                self.native_prelease()
        check.assert_not_called()
        self.assertFalse((self.runtime / postflight.PRELEASE).exists())

    def test_native_preflight_refuses_receipts_changed_during_reader_access(self):
        self.signed_prepared()
        cdn = self.runtime / "community-cdn-verified.json"

        def changed(_binding):
            cdn.write_bytes(cdn.read_bytes() + b"\n")
            return {"status": "preflight_pass"}

        with (patch.object(postflight, "native_preflight", side_effect=changed),
              patch.object(postflight, "require_live_locale_parent")):
            with self.assertRaisesRegex(Blocked, "prelease_stage_changed"):
                self.native_prelease()
        self.assertFalse((self.runtime / postflight.PRELEASE).exists())

    def publish_args(self, generation=GENERATION):
        return ["publish", "--generation", generation,
                "--cdn-base-url", "https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@" + "d" * 40,
                "--cdn-proof", str(self.runtime / "generation-proof.json"),
                "--reader-inventory", str(self.runtime / "reader-inventory.json"),
                "--expected-parent-authority-sha256", digest(postflight.go_canonical_json_bytes(
                    {"generation": "2026-12-15 00:00:00.000001"})),
                "--reader-timeout-seconds", "90", "--clickhouse-client", str(self.runtime / "clickhouse-client")]

    def test_protected_release_receipt_survives_runtime_loss_and_readback_resumes_without_publishing(self):
        self.signed_prepared()

        def publisher_receipt():
            print(json.dumps(self.receipt))
            return 0

        publish = Mock(side_effect=publisher_receipt)
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(postflight.run_signed_publication(self.runtime, self.publish_args(), publish), 0)
            self.assertEqual(postflight.run_signed_publication(self.runtime, self.publish_args(), publish), 0)
        self.assertEqual(list(map(json.loads, output.getvalue().splitlines())), [self.receipt] * 2)
        publish.assert_called_once_with()
        intent, = (self.journal / postflight.PUBLICATION_INTENTS).iterdir()
        self.runtime.rename(self.runtime.with_name("lost-runtime"))
        with patch.object(postflight, "readback", return_value=PROOF) as readback:
            result = postflight.resume_publication_readback(intent)
            self.assertEqual(postflight.resume_publication_readback(intent), result)
        readback.assert_called_once()
        self.assertEqual(result["transition_id"], TRANSITION)
        self.assertEqual(result["status"], "verified")
        self.assertEqual(result["native_receipt_sha256"], digest(canonical(self.receipt)))

    def test_unknown_native_outcome_blocks_a_second_publisher_invocation(self):
        self.signed_prepared()
        publish = Mock(side_effect=RuntimeError("fixture process interrupted"))
        with self.assertRaisesRegex(RuntimeError, "process interrupted"):
            postflight.run_signed_publication(self.runtime, self.publish_args(), publish)
        with self.assertRaisesRegex(Blocked, "publication_outcome_unknown"):
            postflight.run_signed_publication(self.runtime, self.publish_args(), publish)
        intent, = (self.journal / postflight.PUBLICATION_INTENTS).iterdir()
        with self.assertRaisesRegex(Blocked, "publication_outcome_unknown"):
            postflight.resume_publication_readback(intent)
        publish.assert_called_once_with()

    def test_signed_publication_rejects_wrong_parent_before_opening_intent(self):
        self.signed_prepared()
        args = self.publish_args()
        args[args.index("--expected-parent-authority-sha256") + 1] = "0" * 64
        publish = Mock()
        with self.assertRaisesRegex(Blocked, "publication_operands"):
            postflight.run_signed_publication(self.runtime, args, publish)
        self.assertFalse((self.journal / postflight.PUBLICATION_INTENTS).exists())
        publish.assert_not_called()

    def test_signed_workshop_requires_the_matching_native_preflight_receipt(self):
        self.signed_prepared()
        plan_path = self.runtime / postflight.PLAN
        plan, _ = postflight.read_record(plan_path)
        plan["batches"] = {postflight.WORKSHOP_EDITIONS: {}}
        plan_path.write_bytes(canonical(plan))
        publish = Mock()
        with self.assertRaisesRegex(Blocked, "workshop_native_preflight_missing"):
            postflight.run_signed_publication(self.runtime, self.publish_args(), publish)
        self.record(postflight.PRELEASE, {"schema": postflight.PRELEASE_SCHEMA, "status": "preflight_pass"})
        with self.assertRaisesRegex(Blocked, "workshop_native_preflight_changed"):
            postflight.run_signed_publication(self.runtime, self.publish_args(), publish)
        self.assertFalse((self.journal / postflight.PUBLICATION_INTENTS).exists())
        publish.assert_not_called()

    def test_signed_publication_rejects_duplicate_generation_operands_before_opening_intent(self):
        self.signed_prepared()
        publish = Mock()
        with self.assertRaisesRegex(Blocked, "publication_operands"):
            postflight.run_signed_publication(self.runtime, self.publish_args() + ["--generation", "different"], publish)
        self.assertFalse((self.journal / postflight.PUBLICATION_INTENTS).exists())
        publish.assert_not_called()

    def test_rebuilding_generation_for_same_signed_inputs_cannot_publish_twice(self):
        self.signed_prepared()

        def publisher_receipt():
            print(json.dumps(self.receipt))
            return 0

        publish = Mock(side_effect=publisher_receipt)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(postflight.run_signed_publication(self.runtime, self.publish_args(), publish), 0)
        next_generation = "2026-12-16 00:00:00.000002"
        proof_path = self.runtime / "generation-proof.json"
        export_path = self.runtime / "community-export.json"
        cdn_path = self.runtime / "community-cdn-verified.json"
        plan_path = self.runtime / postflight.PLAN
        proof, _ = postflight.read_record(proof_path)
        export, _ = postflight.read_record(export_path)
        cdn, _ = postflight.read_record(cdn_path)
        plan, _ = postflight.read_record(plan_path)
        for record in (proof, export, cdn, plan):
            record["generation"] = next_generation
        cdn["proof_sha256"] = digest(canonical(proof))
        plan["staging"] = postflight.signed_stage_binding(export, digest(canonical(export)), cdn, digest(canonical(cdn)))
        for path, record in ((proof_path, proof), (export_path, export), (cdn_path, cdn), (plan_path, plan)):
            path.write_bytes(canonical(record))
        with self.assertRaisesRegex(Blocked, "publication_intent_changed"):
            postflight.run_signed_publication(self.runtime, self.publish_args(next_generation), publish)
        publish.assert_called_once_with()

    def test_selected_release_requires_immutable_cdn_verification_before_a_plan(self):
        export = {"generation": GENERATION, "editorial_handoff_status": "selected",
                  "editorial_handoff_sha256": "b" * 64, "locale_parent_authority": "c" * 64}
        self.record("community-export.json", export)
        cdn = {"status": "verified", "generation": GENERATION, "commit_sha": self.plan["cdn_commit"],
               "workshop_complete": True}
        self.record("community-cdn-verified.json", cdn)
        provenance = {key: value for key, value in export.items() if key.startswith("editorial_handoff_")}
        with (patch.object(postflight, "read_handoff", return_value=({"locales": {}}, provenance)),
              patch.object(postflight, "prepare_batch") as batch):
            with self.assertRaisesRegex(Blocked, "cdn_locales"):
                postflight.prepare(self.runtime, self.handoff)
            batch.assert_not_called()
        self.assertFalse((self.runtime / postflight.PLAN).exists())

    def test_pending_public_readback_can_resume_without_publishing_and_is_idempotent(self):
        self.selected()
        with patch.object(postflight, "readback", side_effect=Blocked("public_unavailable")):
            with self.assertRaisesRegex(Blocked, "released_readback_pending"):
                postflight.released(self.runtime, self.journal)
        checkpoint = self.journal / TRANSITION
        self.assertTrue((checkpoint / "request.json").is_file())
        self.assertFalse((checkpoint / postflight.RESULT).exists())
        with patch.object(postflight, "readback", return_value=PROOF) as readback:
            report = postflight.verify_checkpoint(checkpoint)
            self.assertEqual(report["status"], "verified")
            self.assertEqual(report["transition_id"], TRANSITION)
            self.assertEqual(report["cdn_commit"], self.plan["cdn_commit"])
            self.assertEqual(postflight.released(self.runtime), report)
            readback.assert_called_once()

    def test_wrong_generation_does_not_create_checkpoint(self):
        self.receipt["generation"] = "different"
        self.selected()
        with self.assertRaisesRegex(Blocked, "unreleased"):
            postflight.released(self.runtime, self.journal)
        self.assertFalse((self.journal / TRANSITION).exists())

    def test_prepare_checks_journal_storage_before_publisher_use(self):
        export = {"generation": GENERATION, "editorial_handoff_status": "selected",
                  "editorial_handoff_sha256": "b" * 64, "locale_parent_authority": "c" * 64}
        self.record("community-export.json", export)
        self.record("community-cdn-verified.json",
                    {"status": "verified", "generation": GENERATION, "commit_sha": self.plan["cdn_commit"],
                     "workshop_complete": True})
        provenance = {key: value for key, value in export.items() if key.startswith("editorial_handoff_")}
        with (patch.object(postflight, "read_handoff", return_value=({"covers": {}}, provenance)),
              patch.object(postflight, "prepare_batch", return_value=BATCH)):
            with patch.object(postflight, "TemporaryFile", side_effect=OSError("fixture journal cannot write")):
                with self.assertRaises(OSError):
                    postflight.prepare(self.runtime, self.handoff)
                self.assertFalse((self.runtime / postflight.PLAN).exists())
            self.assertEqual(postflight.prepare(self.runtime, self.handoff),
                             {"status": "prepared", "batches": ["covers"]})
        plan, _ = postflight.read_record(self.runtime / postflight.PLAN)
        self.assertEqual(plan["journal"], postflight.journal_identity(self.journal))
        self.assertEqual(list(self.journal.iterdir()), [])

    def test_replaced_journal_cannot_record_an_already_committed_release(self):
        self.selected()
        self.journal.rename(self.journal.with_name("former-readback-journal"))
        self.journal.mkdir(mode=0o700)
        with patch.object(postflight, "readback") as check:
            with self.assertRaisesRegex(Blocked, "journal_changed"):
                postflight.released(self.runtime, self.journal)
            check.assert_not_called()

    def test_sealed_owner_directory_rejects_editorial_paths_before_access(self):
        sealed = self.runtime.parent / "sealed-publication-inputs"
        sealed.mkdir(mode=0o700)
        with patch.object(handoffs, "OWNER_INPUT_DIR", sealed):
            with self.assertRaisesRegex(Blocked, "editorial_handoff_path"):
                handoffs.read_handoff(sealed / "editorial-handoff.json", "a" * 64)
            with self.assertRaisesRegex(Blocked, "editorial_handoff_path"):
                postflight.journal_identity(sealed / "editorial-readbacks", create=True)
            with self.assertRaisesRegex(Blocked, "editorial_handoff_path"):
                postflight.verify_checkpoint(sealed)
        self.assertEqual(list(sealed.iterdir()), [])

    def test_same_transition_refuses_a_different_plan(self):
        self.selected()
        with patch.object(postflight, "readback", return_value=PROOF):
            postflight.released(self.runtime, self.journal)
        plan_path = self.runtime / postflight.PLAN
        plan_path.write_bytes(canonical({**self.plan, "cdn_commit": "e" * 40}))
        (self.runtime / "community-cdn-verified.json").write_bytes(canonical(
            {"status": "verified", "generation": GENERATION, "commit_sha": "e" * 40}))
        with patch.object(postflight, "readback") as readback:
            with self.assertRaisesRegex(Blocked, "transition_conflict"):
                postflight.released(self.runtime, self.journal)
            readback.assert_not_called()

    def test_scheduled_workflow_preserves_the_current_parent_without_reusing_editorial_handoff(self):
        root = Path(__file__).resolve().parents[1]
        workflow = yaml.safe_load((root / ".github/workflows/r-project-all.yml").read_text())
        job = workflow["jobs"]["community-publication"]
        steps = job["steps"]
        names = [step["name"] for step in steps]
        qualified = names.index("Verify Community publication eligibility")
        parent = names.index("Pin and verify the active Community CDN parent")
        loaded = names.index("Preflight and load exact community generation")
        exported = names.index("Export the exact loaded community generation")
        immutable = names.index("Verify immutable jsDelivr generation and complete Workshop")
        published = names.index("Publish and reopen exact application readers")
        self.assertEqual(sorted((qualified, parent, loaded, exported, immutable, published)),
                         [qualified, parent, loaded, exported, immutable, published])
        self.assertIn('"previous_generation"', steps[loaded]["run"])
        export_script = steps[exported]["run"]
        self.assertIn('--locale-parent "$parent"', export_script)
        tag = "refs/tags/webr-community-publish-user2004-editions-c351105-canonical-checkout-20261222-once"
        checkout = steps[names.index("Checkout the certified Workshop-only snapshot loader")]
        self.assertEqual(checkout["if"],
                         f"steps.publication_admission.outputs.publish == 'true' && github.ref == '{tag}'")
        self.assertEqual(checkout["with"]["ref"], "${{ env.WORKSHOP_SQL_LOADER_COMMIT_SHA }}")
        self.assertEqual(job["env"]["STATGROUND_SQL_COMMIT_SHA"], "bb496e25d6e2f55f631b6ba318f3e2ac5dbf7a3c")
        load_script = steps[loaded]["run"]
        tag_guard = f'if [[ "$GITHUB_REF" == "{tag}" ]]; then'
        self.assertLess(load_script.index(tag_guard), load_script.index('parent_args=(--preserve-parent'))
        self.assertLess(load_script.index('python -B scripts/webr_workshop_edition_release.py'),
                        load_script.index('parent_args=(--preserve-parent'))
        self.assertEqual(load_script.count('"${parent_args[@]}"'), 2)
        workshop_branch = (
            f'if [[ "$GITHUB_REF" == "{tag}" ]]; then\n'
            '  handoff="$(python -B scripts/webr_workshop_edition_release.py)"\n'
            '  editorial_gate+=(--editorial-handoff "$handoff" --workshop-editions-only)\n'
            'fi'
        )
        self.assertEqual(export_script.count(workshop_branch), 1)
        self.assertNotIn("--editorial-handoff", export_script.replace(workshop_branch, ""))
        self.assertIn('--expected-parent-authority-sha256 "$parent_sha256"', steps[published]["run"])
        staged = names.index("Prepare the signed Workshop publication journal")
        self.assertLess(immutable, staged)
        self.assertLess(staged, published)
        self.assertEqual(steps[staged]["if"],
                         f"steps.publication_admission.outputs.publish == 'true' && github.ref == '{tag}'")
        script = steps[staged]["run"]
        self.assertLess(script.index("install -m 0600"), script.index("editorial_release.py prepare"))
        self.assertLess(script.index("editorial_release.py prepare"), script.index("editorial_release.py native-preflight"))
        self.assertIn('--runner-temp "$COMMUNITY_RUNTIME_DIR" --cdn-proof "$proof"', script)
        self.assertLess(script.index("git remote get-url origin"), script.index("editorial_release.py native-preflight"))
        self.assertIn("git remote set-url origin https://github.com/statground/Statground_Data_R-project.git", script)
        self.assertIn('--cdn-proof "$proof"', steps[published]["run"])
        verified = names.index("Verify the published useR! 2004 editions")
        self.assertIn("editorial_release.py released", steps[verified]["run"])


if __name__ == "__main__":
    unittest.main()
