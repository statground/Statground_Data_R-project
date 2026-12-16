import contextlib
import fcntl
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import yaml

import community_editorial_handoff as handoffs
from materialize_community_publication_runtime import write_owner_only
from owned_publication import Blocked, canonical, digest
import publish_webr_community_editorial_native as native_owner
import verify_community_editorial_release as postflight


TRANSITION = "9085370d-490a-2b4e-da0e-81d7dd2fc836"
ACK = "b494a6e0-2428-241f-060a-d1bb814646d3"
GENERATION = "2026-12-16 00:00:00.000001"
PARENT = "2026-12-15 00:00:00.000001"
SOURCE = "a" * 40
BUNDLE = "e" * 64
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
            self.assertEqual(postflight.bind_workflow_prelease(self.runtime, SOURCE, self.runtime / "irrelevant"),
                             {"status": "not_selected"})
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
        parent = {"generation": PARENT}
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
        return postflight.prelease(self.runtime, SOURCE, self.runtime, self.runtime / "generation-proof.json",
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
                "--reader-timeout-seconds", "90", "--clickhouse-client", str(self.runtime / "clickhouse-client")]

    def run_candidate(self, publish, argv=None):
        return postflight.run_signed_publication(
            self.runtime, argv if argv is not None else self.publish_args(), lambda **_parent: publish(),
            source_sha=SOURCE, bundle_sha256=BUNDLE,
        )

    def ready_for_publication(self):
        self.signed_prepared()

        def native_report(args):
            return {"status": "preflight_pass", "generation": args.generation, "current_generation": PARENT,
                    "reader_count": 3, "source_sha": SOURCE, "bundle_sha256": BUNDLE, "sql_sha": postflight.SQL_SHA,
                    "cdn_commit": args.cdn_commit, "cdn_proof_sha256": args.cdn_proof_sha256}

        with (patch.object(postflight, "native_preflight", side_effect=native_report),
              patch.object(postflight, "require_live_locale_parent")):
            return self.native_prelease()

    def test_missing_preflight_blocks_the_publisher_without_consuming_the_intent(self):
        self.signed_prepared()
        publish = Mock()
        with self.assertRaisesRegex(Blocked, "prelease_receipt_missing"):
            self.run_candidate(publish)
        self.assertEqual(list(self.journal.glob("publication-intents/*/intent.json")), [])
        publish.assert_not_called()

    def test_mismatched_preflight_blocks_the_publisher_without_consuming_the_intent(self):
        original = self.ready_for_publication()
        publish = Mock()
        for field, value in (("postflight_plan_sha256", "1" * 64), ("current_generation", GENERATION),
                             ("cdn_proof_sha256", "2" * 64), ("source_sha", "3" * 40),
                             ("bundle_sha256", "4" * 64)):
            with self.subTest(field=field):
                (self.runtime / postflight.PRELEASE).write_bytes(canonical({**original, field: value}))
                with self.assertRaisesRegex(Blocked, "prelease_receipt_changed"):
                    self.run_candidate(publish)
        self.assertEqual(list(self.journal.glob("publication-intents/*/intent.json")), [])
        publish.assert_not_called()

    def test_missing_signed_export_marker_does_not_fall_back_to_ordinary_publishing(self):
        _, export = self.signed_prepared()
        export.pop("editorial_transfer_receipt_sha256")
        (self.runtime / "community-export.json").write_bytes(canonical(export))
        publish = Mock()
        with self.assertRaisesRegex(Blocked, "prelease_stage_changed"):
            self.run_candidate(publish)
        publish.assert_not_called()

    def test_workflow_preflight_is_bound_and_accepted_by_the_same_publish_gate(self):
        self.signed_prepared()
        raw = {"status": "preflight_pass", "generation": GENERATION, "current_generation": PARENT,
               "orphan_bootstrap_ready": False, "reader_count": 3, "prelease_runtime_bundle_sha256": BUNDLE}
        self.record(postflight.WORKFLOW_PREFLIGHT, raw)
        with patch.object(postflight, "prelease_source_selection", return_value={"bundle_sha256": BUNDLE}):
            bound = postflight.bind_workflow_prelease(self.runtime, SOURCE, self.runtime / "generation-proof.json")
        self.assertEqual(bound["workflow_preflight_sha256"], digest(canonical(raw)))

        def publisher_receipt():
            print(json.dumps(self.receipt))
            return 0

        publish = Mock(side_effect=publisher_receipt)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(self.run_candidate(publish), 0)
        publish.assert_called_once_with()

    def test_workflow_receipt_for_a_different_parent_cannot_be_bound(self):
        self.signed_prepared()
        self.record(postflight.WORKFLOW_PREFLIGHT,
                    {"status": "preflight_pass", "generation": GENERATION, "current_generation": GENERATION,
                     "orphan_bootstrap_ready": False, "reader_count": 3, "prelease_runtime_bundle_sha256": BUNDLE})
        with (patch.object(postflight, "prelease_source_selection", return_value={"bundle_sha256": BUNDLE}),
              self.assertRaisesRegex(Blocked, "prelease_reader_receipt_changed")):
            postflight.bind_workflow_prelease(self.runtime, SOURCE, self.runtime / "generation-proof.json")
        self.assertFalse((self.runtime / postflight.PRELEASE).exists())

    def test_workflow_receipt_requires_the_current_bundle_to_have_passed_epoch_checks(self):
        self.signed_prepared()
        raw = {"status": "preflight_pass", "generation": GENERATION, "current_generation": PARENT,
               "orphan_bootstrap_ready": False, "reader_count": 3}
        self.record(postflight.WORKFLOW_PREFLIGHT, raw)
        for report in (raw, {**raw, "prelease_runtime_bundle_sha256": "f" * 64}):
            (self.runtime / postflight.WORKFLOW_PREFLIGHT).write_bytes(canonical(report))
            with (patch.object(postflight, "prelease_source_selection", return_value={"bundle_sha256": BUNDLE}),
                  self.assertRaisesRegex(Blocked, "prelease_reader_receipt_changed")):
                postflight.bind_workflow_prelease(self.runtime, SOURCE, self.runtime / "generation-proof.json")
        self.assertFalse((self.runtime / postflight.PRELEASE).exists())

    def test_protected_release_receipt_survives_runtime_loss_and_readback_resumes_without_publishing(self):
        self.ready_for_publication()

        def publisher_receipt():
            print(json.dumps(self.receipt))
            return 0

        publish = Mock(side_effect=publisher_receipt)
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(self.run_candidate(publish), 0)
            (self.runtime / postflight.PRELEASE).unlink()
            self.assertEqual(self.run_candidate(publish), 0)
        self.assertEqual(list(map(json.loads, output.getvalue().splitlines())), [self.receipt] * 2)
        publish.assert_called_once_with()
        intent, = (self.journal / postflight.PUBLICATION_INTENTS).iterdir()
        self.assertIn("prelease_sha256", postflight.read_record(intent / "intent.json")[0])
        self.runtime.rename(self.runtime.with_name("lost-runtime"))
        pending = postflight.publication_status(self.journal, intent.name)
        self.assertEqual(pending["status"], "applied")
        self.assertEqual(pending["transition_id"], TRANSITION)
        self.assertFalse((self.journal / TRANSITION).exists())
        with patch.object(postflight, "readback", return_value=PROOF) as readback:
            recovered = postflight.retry_latest_publication(self.journal)
            result = postflight.resume_publication_readback(intent)
            self.assertEqual(recovered, {**result, "unknown_outcomes": 0})
            self.assertEqual(postflight.resume_publication_readback(intent), result)
        readback.assert_called_once()
        self.assertEqual(result["transition_id"], TRANSITION)
        self.assertEqual(result["status"], "verified")
        self.assertEqual(result["native_receipt_sha256"], digest(canonical(self.receipt)))
        verified = postflight.publication_status(self.journal, intent.name)
        self.assertEqual(verified["status"], "live_verified")
        self.assertEqual(verified["native_receipt_sha256"], pending["native_receipt_sha256"])
        self.assertEqual(verified["readback_receipt_sha256"],
                         postflight.read_record(self.journal / TRANSITION / postflight.RESULT)[1])
        cli = subprocess.run(
            [sys.executable, "-EsB", postflight.__file__, "publication-status", "--journal", str(self.journal),
             "--intent-sha256", intent.name], env={"PATH": os.defpath}, capture_output=True, check=True, timeout=8,
        )
        self.assertEqual(json.loads(cli.stdout), verified)
        (intent / postflight.NATIVE_RECEIPT).write_bytes(canonical({**self.receipt, "fence_token": 10}))
        with self.assertRaisesRegex(Blocked, "postflight_checkpoint"):
            postflight.publication_status(self.journal, intent.name)

    def test_publication_status_distinguishes_missing_journal_and_missing_intent(self):
        blocked = postflight.publication_status(self.journal, "b" * 64)
        self.assertEqual((blocked["status"], blocked["reason"]),
                         ("blocked", "community_publication_journal_unavailable"))
        self.assertFalse(self.journal.exists())
        postflight.journal_identity(self.journal, create=True)
        result = postflight.publication_status(self.journal, "b" * 64)
        self.assertEqual(result["status"], "not_submitted")
        self.assertFalse((self.journal / postflight.PUBLICATION_INTENTS).exists())

    def test_publication_status_observes_a_receipt_written_during_the_query(self):
        intent = self.journal_candidate("a")

        def publisher_finished(_root):
            write_owner_only(intent / postflight.NATIVE_RECEIPT, canonical(self.receipt))
            return False

        with patch.object(postflight, "publisher_is_running", side_effect=publisher_finished):
            status = postflight.publication_status(self.journal, intent.name)
        self.assertEqual((status["status"], status["transition_id"]), ("applied", TRANSITION))
        self.assertFalse((self.journal / TRANSITION).exists())

    def test_unknown_native_outcome_blocks_a_second_publisher_invocation(self):
        self.ready_for_publication()
        def abort_publication():
            intent, = (self.journal / postflight.PUBLICATION_INTENTS).iterdir()
            self.assertEqual(postflight.publication_status(self.journal, intent.name)["status"], "running")
            raise RuntimeError("fixture process interrupted")

        publish = Mock(side_effect=abort_publication)
        with self.assertRaisesRegex(RuntimeError, "process interrupted"):
            self.run_candidate(publish)
        with self.assertRaisesRegex(Blocked, "publication_outcome_unknown"):
            self.run_candidate(publish)
        intent, = (self.journal / postflight.PUBLICATION_INTENTS).iterdir()
        status = postflight.publication_status(self.journal, intent.name)
        self.assertEqual((status["status"], status["reason"]), ("blocked", "community_publication_outcome_unknown"))
        with self.assertRaisesRegex(Blocked, "publication_outcome_unknown"):
            postflight.resume_publication_readback(intent)
        self.assertEqual(postflight.retry_latest_publication(self.journal),
                         {"status": "no_released_publication", "unknown_outcomes": 1})
        publish.assert_called_once_with()

    def native_preparation_fixture(self, stack):
        signed, export = self.signed_prepared()
        cdn, _ = postflight.read_record(self.runtime / "community-cdn-verified.json")
        proof = (self.runtime / "generation-proof.json").read_bytes()
        for name in (postflight.PLAN, "community-cdn-verified.json", "generation-proof.json"):
            (self.runtime / name).unlink()
        scope = {key: value for key, value in export.items() if key in {
            "editorial_handoff_status", "editorial_handoff_sha256", "editorial_transfer_receipt_sha256",
            "editorial_packet_candidate_sha256",
        }}
        checkout = self.editorial / "pinned-cdn"
        checkout.mkdir(mode=0o700)
        args = (self.runtime, self.runtime.parent, Path("/pinned/archive"), SOURCE,
                checkout, cdn["commit_sha"], self.handoff)

        def native_report(request):
            self.assertEqual(request.cdn_proof.read_bytes(), proof)
            return {"status": "preflight_pass", "generation": GENERATION, "current_generation": PARENT,
                    "reader_count": 3, "source_sha": SOURCE, "bundle_sha256": BUNDLE, "sql_sha": postflight.SQL_SHA,
                    "cdn_commit": cdn["commit_sha"], "cdn_proof_sha256": digest(proof)}

        stack.enter_context(patch.dict(os.environ, {"R_ECOSYSTEM_CONTENT_KEY": "synthetic-content-key"}, clear=True))
        stack.enter_context(patch.object(native_owner, "qualified_source", return_value={"bundle_sha256": BUNDLE}))
        stack.enter_context(patch.object(native_owner, "native_owner_input_bundles"))
        stack.enter_context(patch.object(native_owner, "check_cdn_checkout"))
        stack.enter_context(patch.object(native_owner, "source_file", return_value=proof))
        stack.enter_context(patch.object(native_owner, "require_live_locale_parent"))
        stack.enter_context(patch.object(postflight, "require_live_locale_parent"))
        stack.enter_context(patch.object(postflight, "exact_repo"))
        for module in (native_owner, postflight):
            stack.enter_context(patch.object(module, "read_handoff", return_value=({"covers": signed}, scope)))
        return args, cdn, {
            "testgo": stack.enter_context(patch.object(handoffs.SignedEditorialInput, "verify_testgo", autospec=True)),
            "cdn": stack.enter_context(patch.object(native_owner, "verify_cdn", return_value=cdn)),
            "preflight": stack.enter_context(patch.object(postflight, "native_preflight", side_effect=native_report)),
            "publish": stack.enter_context(patch.object(native_owner, "invoke_checked_sql_publisher")),
        }

    def test_native_preparation_binds_cdn_and_testgo_once_without_publishing(self):
        with contextlib.ExitStack() as stack:
            args, cdn, calls = self.native_preparation_fixture(stack)
            receipt = native_owner.prepare_release(*args)
            self.assertEqual(native_owner.prepare_release(*args), receipt)
            self.assertEqual(receipt["status"], "preflight_pass")
            self.assertEqual(receipt["cdn_proof_sha256"], cdn["proof_sha256"])
            calls["testgo"].assert_called_once()
            calls["cdn"].assert_called_once()
            calls["preflight"].assert_called_once()
            calls["publish"].assert_not_called()
        self.assertFalse((self.journal / postflight.PUBLICATION_INTENTS).exists())
        self.assertEqual(postflight.read_record(self.runtime / postflight.PRELEASE)[0], receipt)

    def test_native_preparation_rejects_a_different_CDN_receipt_before_staging(self):
        with contextlib.ExitStack() as stack:
            args, cdn, calls = self.native_preparation_fixture(stack)
            calls["cdn"].return_value = {**cdn, "commit_sha": "f" * 40}
            with self.assertRaisesRegex(Blocked, "community_native_cdn_receipt_invalid"):
                native_owner.prepare_release(*args)
            calls["preflight"].assert_not_called()
            calls["publish"].assert_not_called()
        self.assertFalse((self.runtime / postflight.PLAN).exists())
        self.assertFalse((self.runtime / "community-cdn-verified.json").exists())

    def test_native_preparation_does_not_repeat_an_in_progress_verification(self):
        lock = self.runtime / "native-prepare.lock"
        write_owner_only(lock, b"")
        with lock.open("rb") as fd, patch.object(native_owner, "prepare_in_lock") as prepare_pipeline:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            status = native_owner.prepare_release(self.runtime, self.runtime.parent, Path("/pinned/archive"),
                                                  SOURCE, Path("/pinned/cdn"), "d" * 40, self.handoff)
        self.assertEqual(status["status"], "running")
        prepare_pipeline.assert_not_called()

    def test_native_owner_apply_uses_qualified_parent_and_publishes_twice_requested_intent_once(self):
        self.ready_for_publication()
        plan, _ = postflight.read_record(self.runtime / postflight.PLAN)
        allocation = {"bundle_sha256": BUNDLE}

        def publisher_receipt(argv, **options):
            self.assertEqual(argv[0], "publish")
            self.assertEqual(options["prelease_selection"], allocation)
            self.assertEqual(options["expected_parent_authority_sha256"], plan["staging"]["parent_authority"])
            self.assertTrue(options["recheck"]())
            print(json.dumps(self.receipt))
            return 0

        def materialized(inputs, _root, *_owner_inputs, **options):
            self.assertEqual(options["native_source_sha"], SOURCE)
            inputs.mkdir(mode=0o700)

        def apply():
            return native_owner.apply_prepared(self.runtime, self.runtime.parent, Path("/pinned/archive"), SOURCE)

        publish = Mock(side_effect=publisher_receipt)
        owner_inputs = Mock(return_value=({}, {}, {}, b"sealed bundle"))
        with (patch.dict(os.environ, {}, clear=True),
              patch.object(native_owner.subprocess, "check_output", return_value=b""),
              patch.object(native_owner, "prelease_source_selection", return_value=allocation),
              patch.object(native_owner, "native_owner_input_bundles", owner_inputs),
              patch.object(native_owner, "native_runtime_parent", return_value=self.runtime.parent),
              patch.object(native_owner, "materialize", side_effect=materialized),
              patch.object(native_owner, "install_native_preflight_client"),
              patch.object(native_owner, "require_live_locale_parent") as parent,
              patch.object(native_owner, "invoke_checked_sql_publisher", publish),
              patch.object(postflight, "readback", return_value=PROOF) as readback):
            result = apply()
            self.assertEqual(apply(), result)
        self.assertEqual((result["status"], result["transition_id"]), ("live_verified", TRANSITION))
        owner_inputs.assert_called_once_with(SOURCE, postflight.SQL_SHA)
        parent.assert_called_once_with(plan["staging"]["parent_authority"])
        publish.assert_called_once()
        readback.assert_called_once()
        self.assertEqual(list(self.runtime.parent.glob("community-native-publish-*")), [])

    def test_native_owner_apply_refuses_missing_preflight_before_loading_credentials(self):
        self.ready_for_publication()
        (self.runtime / postflight.PRELEASE).unlink()
        with (patch.object(native_owner, "prelease_source_selection", return_value={"bundle_sha256": BUNDLE}),
              patch.object(native_owner.subprocess, "check_output", return_value=b""),
              patch.object(native_owner, "native_owner_input_bundles") as owner_inputs,
              patch.object(native_owner, "invoke_checked_sql_publisher") as publish):
            with self.assertRaisesRegex(Blocked, "community_prelease_receipt_missing"):
                native_owner.apply_prepared(self.runtime, self.runtime.parent, Path("/pinned/archive"), SOURCE)
        owner_inputs.assert_not_called()
        publish.assert_not_called()
        self.assertFalse((self.journal / postflight.PUBLICATION_INTENTS).exists())

    def test_native_plan_pin_prevents_falling_back_to_unqualified_publish(self):
        publish = Mock()
        with self.assertRaisesRegex(Blocked, "community_prelease_stage_changed"):
            postflight.run_signed_publication(self.runtime, self.publish_args(), publish, source_sha=SOURCE,
                                              bundle_sha256=BUNDLE, expected_plan_sha="f" * 64)
        publish.assert_not_called()

    def test_signed_workflow_readback_binds_the_same_durable_receipt_as_recovery(self):
        self.ready_for_publication()

        def publisher_receipt():
            print(json.dumps(self.receipt))
            return 0

        with contextlib.redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(self.run_candidate(publisher_receipt), 0)
        runtime_receipt = self.runtime / "community-publish-receipt.json"
        write_owner_only(runtime_receipt, stdout.getvalue().encode("utf-8"))
        with patch.object(postflight, "readback", return_value=PROOF) as readback:
            first = postflight.released(self.runtime, self.journal)
            second = postflight.retry_latest_publication(self.journal)
        self.assertEqual(first["native_receipt_sha256"], digest(canonical(self.receipt)))
        self.assertEqual(second, {**first, "unknown_outcomes": 0})
        readback.assert_called_once()
        cli = subprocess.run(
            [sys.executable, "-EsB", postflight.__file__, "retry-latest-publication", "--journal", str(self.journal)],
            env={"PATH": os.defpath}, capture_output=True, check=True, timeout=8,
        )
        self.assertEqual(json.loads(cli.stdout)["native_receipt_sha256"], first["native_receipt_sha256"])

        changed = {**self.receipt, "fence_token": self.receipt["fence_token"] + 1}
        runtime_receipt.write_bytes(canonical(changed))
        with self.assertRaisesRegex(Blocked, "native_receipt_changed"):
            postflight.released(self.runtime, self.journal)

    def journal_candidate(self, candidate, fence=None, transition=TRANSITION):
        plan = {**self.plan, "journal": postflight.journal_identity(self.journal, create=True)}
        identity = {"parent_authority": "f" * 64, "candidates": {"covers": candidate * 64}}
        path = self.journal / postflight.PUBLICATION_INTENTS / digest(canonical(identity))
        path.parent.mkdir(mode=0o700, exist_ok=True)
        path.mkdir(mode=0o700)
        intent = {"schema": postflight.PUBLICATION_INTENT_SCHEMA, "identity": identity, "plan": plan}
        write_owner_only(path / "intent.json", canonical(intent))
        if fence is not None:
            receipt = {**self.receipt, "fence_token": fence, "transition_id": transition}
            write_owner_only(path / postflight.NATIVE_RECEIPT, canonical(receipt))
        return path

    def test_recovery_checks_only_the_latest_confirmed_release_and_counts_unknown_outcomes(self):
        self.journal_candidate("a", 12, ACK)
        self.journal_candidate("b", 9)
        self.journal_candidate("c")
        with patch.object(postflight, "readback", return_value=PROOF) as readback:
            result = postflight.retry_latest_publication(self.journal)
            self.assertEqual(postflight.retry_latest_publication(self.journal), result)
        self.assertEqual(result["transition_id"], ACK)
        self.assertEqual(result["unknown_outcomes"], 1)
        readback.assert_called_once()
        self.assertFalse((self.journal / TRANSITION).exists())

    def test_recovery_rejects_conflicting_newest_receipts_before_readback(self):
        self.journal_candidate("a", 12, ACK)
        self.journal_candidate("b", 12)
        with patch.object(postflight, "readback") as readback:
            with self.assertRaisesRegex(Blocked, "native_fence_conflict"):
                postflight.retry_latest_publication(self.journal)
        readback.assert_not_called()

    def test_scheduled_readback_does_not_report_failure_while_verification_is_running(self):
        self.journal_candidate("a", 12)
        checkpoint = self.journal / TRANSITION
        checkpoint.mkdir(mode=0o700)
        lock_path = checkpoint / "verify.lock"
        write_owner_only(lock_path, b"")
        with lock_path.open("r+b") as lock, patch.object(postflight, "readback") as readback:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertEqual(postflight.retry_latest_publication(self.journal),
                             {"status": "verification_in_progress", "unknown_outcomes": 0})
        readback.assert_not_called()

    def test_signed_publication_rejects_duplicate_generation_operands_before_opening_intent(self):
        self.signed_prepared()
        publish = Mock()
        with self.assertRaisesRegex(Blocked, "publication_operands"):
            self.run_candidate(publish, self.publish_args() + ["--generation", "different"])
        self.assertFalse((self.journal / postflight.PUBLICATION_INTENTS).exists())
        publish.assert_not_called()

    def test_rebuilding_generation_for_same_signed_inputs_cannot_publish_twice(self):
        self.ready_for_publication()

        def publisher_receipt():
            print(json.dumps(self.receipt))
            return 0

        publish = Mock(side_effect=publisher_receipt)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(self.run_candidate(publish), 0)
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
            self.run_candidate(publish, self.publish_args(next_generation))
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
            self.assertEqual(postflight.released(self.runtime, self.journal), report)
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

    def test_workflow_prepares_before_the_publisher_and_seals_afterward(self):
        root = Path(__file__).resolve().parents[1]
        workflow = yaml.safe_load((root / ".github/workflows/r-project-all.yml").read_text())
        job = workflow["jobs"]["community-publication"]
        credentials = Path("/var/lib/webr-community-publication-inputs")
        editorial = Path(job["env"]["COMMUNITY_EDITORIAL_STATE_DIR"])
        self.assertEqual(credentials.parent, editorial.parent)
        self.assertNotEqual(credentials, editorial)
        steps = job["steps"]
        names = [step["name"] for step in steps]
        immutable = names.index("Verify immutable jsDelivr generation and complete Workshop")
        prepared = names.index("Prepare public readback of the selected editorial release")
        preflight = names.index("Preflight exact application reader transition")
        published = names.index("Publish and reopen exact application readers")
        verified = names.index("Verify released editorial content on both public hosts")
        self.assertLess(immutable, prepared)
        self.assertLess(prepared, preflight)
        self.assertLess(preflight, published)
        self.assertLess(published, verified)
        self.assertIn('$COMMUNITY_EDITORIAL_STATE_DIR/editorial-handoff.json', steps[prepared]["run"])
        self.assertIn("m.invoke_source_selected_preflight(sys.argv[1:])", steps[preflight]["run"])
        self.assertIn("verify_community_editorial_release.py bind-workflow-preflight", steps[preflight]["run"])
        self.assertIn('$COMMUNITY_EDITORIAL_STATE_DIR/editorial-readbacks', steps[verified]["run"])
        self.assertIn("verify_community_editorial_release.py released", steps[verified]["run"])
        self.assertNotIn("invoke_source_selected_publisher", steps[verified]["run"])


if __name__ == "__main__":
    unittest.main()
