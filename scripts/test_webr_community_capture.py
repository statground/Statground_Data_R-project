import os
from pathlib import Path
import tempfile
import unittest

import yaml

from capture_webr_community import batch_checkpoint, scoped_config, verify_batch
from collect_r_sources import write_capture_file


class WebRCommunityCaptureTest(unittest.TestCase):
    def test_public_scope_preserves_required_sources_and_excludes_api_collectors(self):
        feed = {"id": "required-rss", "source_type": "community_forum", "type": "rss"}
        reddit = {
            "id": "required-reddit", "source_type": "community_forum", "type": "reddit_subreddit",
            "public_listing_origin": "https://example.org",
        }
        legacy = {**reddit, "id": "legacy-reddit", "public_listing_origin": ""}
        config = {"sources": [legacy, feed, reddit]}
        required = frozenset({feed["id"], reddit["id"]})
        self.assertEqual(scoped_config(config, required)["sources"], [feed, reddit])
        with self.assertRaisesRegex(ValueError, "required source"):
            scoped_config(config, required | {legacy["id"]})

    def test_failed_required_source_is_preserved_as_incomplete(self):
        with tempfile.TemporaryDirectory() as owner:
            batch = Path(owner)
            current_umask = os.umask(0o077)
            try:
                write_capture_file(batch / "capture_config.yaml", yaml.safe_dump({"sources": [{"id": "gone"}]}).encode())
                write_capture_file(batch / "normalized" / "latest.jsonl", b"")
                write_capture_file(
                    batch / "normalized" / "latest_report.json",
                    b'{"item_count":0,"started_at":"first","finished_at":"last","source_counts":{},"errors":[{"source_id":"gone"}]}',
                )
                result = batch_checkpoint(batch, frozenset({"gone"}))
                self.assertEqual(result["failed_sources"], ["gone"])
                self.assertEqual(result["required_received"], [])
                self.assertEqual(result["unreceived_sources"], ["gone"])
                self.assertEqual(result["normalized_rows"], 0)
                self.assertEqual(result["capture_receipts"], {})
                with self.assertRaises(FileNotFoundError):
                    verify_batch(batch)
            finally:
                os.umask(current_umask)
