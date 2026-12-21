import unittest
from unittest.mock import patch

import publish_reviewed_webr_package_cdn as release


class ReviewedPackageReleaseTests(unittest.TestCase):
    parent = {"commit_sha": release.PARENT, "item_count": 31872}
    candidate = {"commit_sha": release.CANDIDATE, "item_count": 31872}

    @patch.object(release, "record_release")
    @patch.object(release, "verify_anchors")
    @patch.object(release, "current_release", return_value=parent)
    @patch.object(release, "github_main", return_value=release.PARENT)
    def test_check_reuses_custody_without_writing(self, ref, _pointer, anchors, record):
        self.assertEqual(release.publish("owner", False), "checked")
        ref.assert_called_once_with("owner")
        anchors.assert_called_once_with()
        record.assert_not_called()

    @patch.object(release, "record_release")
    @patch.object(release, "verify_anchors")
    @patch.object(release, "current_release", return_value=candidate)
    @patch.object(release, "github_main", return_value=release.CANDIDATE)
    def test_already_active_does_not_reinsert(self, ref, _pointer, _anchors, record):
        self.assertEqual(release.publish("owner", True), "already_active")
        ref.assert_called_once_with("owner")
        record.assert_not_called()

    @patch.object(release, "record_release", return_value=False)
    @patch.object(release, "verify_anchors")
    @patch.object(release, "current_release", side_effect=[parent, parent, candidate])
    @patch.object(release, "github_main", side_effect=[release.PARENT, release.CANDIDATE, release.CANDIDATE])
    def test_lost_record_ack_uses_authoritative_readback(self, ref, _pointer, _anchors, record):
        self.assertEqual(release.publish("owner", True), "published")
        self.assertEqual(ref.call_count, 3)
        record.assert_called_once_with(self.parent["item_count"])

    @patch.object(release, "record_release")
    @patch.object(release, "verify_anchors")
    @patch.object(release, "current_release", return_value=parent)
    @patch.object(release, "github_main", return_value="4" * 40)
    def test_changed_repository_parent_refuses_all_writes(self, ref, _pointer, anchors, record):
        with self.assertRaisesRegex(RuntimeError, "repository main"):
            release.publish("owner", True)
        ref.assert_called_once_with("owner")
        anchors.assert_not_called()
        record.assert_not_called()


if __name__ == "__main__":
    unittest.main()
