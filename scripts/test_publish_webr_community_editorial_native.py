from contextlib import ExitStack, redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

import publish_webr_community_editorial_native as native


class EditorInputCheckTest(unittest.TestCase):
    source = "1" * 40
    parent = "2" * 64
    handoff = Path("/var/lib/webr-community-editorial-state/editorial-handoff.json")

    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        item = Mock(spec=native.SignedEditorialInput)
        self.provenance = {"editorial_transfer_receipt_sha256": "4" * 64, "editorial_handoff_sha256": "5" * 64}
        self.selected = self.replace("qualified_source", return_value={"bundle_sha256": "3" * 64})
        self.owner_inputs = self.replace("native_owner_input_bundles")
        self.receiver = self.replace("read_handoff", return_value=({"locales": item}, self.provenance))
        self.selector = self.replace("read_settings", return_value=({}, self.provenance["editorial_handoff_sha256"]))
        self.public = self.replace("require_live_locale_parent")
        self.test_evidence = item.check_test_evidence
        self.testgo = item.verify_testgo

    def replace(self, name, **kwargs):
        return self.stack.enter_context(patch.object(native, name, **kwargs))

    def arguments(self):
        return ["publisher", "--check-inputs", "--source-sha", self.source,
                "--handoff", str(self.handoff), "--expected-parent-authority", self.parent]

    def test_check_reuses_signed_test_evidence_without_live_replay_or_staging(self):
        prepare = self.replace("prepare_release", side_effect=AssertionError("prepare invoked"))
        apply = self.replace("apply_prepared", side_effect=AssertionError("apply invoked"))
        output = StringIO()
        with patch("sys.argv", self.arguments()), redirect_stdout(output):
            self.assertEqual(native.main(), 0)
        self.assertEqual(json.loads(output.getvalue()), {"status": "owner_inputs_verified",
                         "source_sha": self.source, "qualification_bundle_sha256": "3" * 64,
                         "parent_authority_sha256": self.parent,
                         "transfer_receipt_sha256": "4" * 64, "input_types": ["locales"],
                         "test_evidence": "signed_selection_reused", "live_testgo_readback": "required_at_preparation"})
        self.owner_inputs.assert_called_once_with(self.source, native.SQL_SHA)
        self.test_evidence.assert_called_once_with()
        self.testgo.assert_not_called()
        self.public.assert_called_once_with(self.parent)
        self.receiver.assert_called_once_with(self.handoff, self.parent)
        self.selected.assert_called_once_with(self.source)
        prepare.assert_not_called()
        apply.assert_not_called()

    def test_owner_custody_failure_never_reads_a_transfer_or_public_hosts(self):
        self.owner_inputs.side_effect = native.RuntimeInputError("private path and account details")
        output = StringIO()
        with patch("sys.argv", self.arguments()), redirect_stdout(output):
            self.assertEqual(native.main(), 1)
        self.assertEqual(json.loads(output.getvalue()), {"status": "blocked",
                         "reason": "community_native_owner_inputs_unavailable"})
        self.receiver.assert_not_called()
        self.public.assert_not_called()

    def test_selector_change_during_public_readback_blocks_check(self):
        self.selector.return_value = ({}, "6" * 64)
        with self.assertRaisesRegex(native.Blocked, "community_native_editorial_inputs_changed"):
            native.check_editorial_inputs(self.source, self.handoff, self.parent)

    def test_incomplete_signed_locale_evidence_stops_before_public_reads(self):
        self.test_evidence.side_effect = native.Blocked("community_transfer_locale_coverage")
        with self.assertRaisesRegex(native.Blocked, "community_transfer_locale_coverage"):
            native.check_editorial_inputs(self.source, self.handoff, self.parent)
        self.public.assert_not_called()
        self.testgo.assert_not_called()

    def test_check_does_not_accept_staging_arguments(self):
        with patch("sys.argv", [*self.arguments(), "--runtime-dir", "/tmp/unused"]), redirect_stderr(StringIO()):
            with self.assertRaises(SystemExit) as error:
                native.main()
        self.assertEqual(error.exception.code, 2)
        self.selected.assert_not_called()

    def test_authority_check_is_shared_and_rejects_stale_test_evidence(self):
        selected = {kind: Mock(entry={"test_authority": self.parent}) for kind in ("locales", "covers")}
        current = self.replace("has_steady_community_authority", return_value=True)
        native.require_signed_testgo_authority(selected)
        current.assert_called_once_with("https://testgo.web-r.org", self.parent)
        current.return_value = False
        with self.assertRaisesRegex(native.Blocked, "community_transfer_testgo_authority_changed"):
            native.require_signed_testgo_authority(selected)
        for editorial in selected.values():
            editorial.verify_testgo.assert_not_called()


if __name__ == "__main__":
    unittest.main()
