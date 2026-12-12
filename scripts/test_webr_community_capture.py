import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import yaml

from capture_webr_community import batch_checkpoint, capture_daily, scoped_config, verify_batch
from collect_r_sources import write_capture_file


class WebRCommunityCaptureTest(unittest.TestCase):
    def test_daily_capture_retries_incomplete_collection_and_reuses_verified_batch(self):
        with tempfile.TemporaryDirectory() as archive:
            root = Path(archive)
            batches = {}

            def capture(day, *_):
                index = len(batches)
                batch = day / f"community-{index:08d}"
                batch.mkdir(mode=0o700)
                write_capture_file(batch / "checkpoint.json", b"{}")
                batches[batch] = {
                    "batch": batch.name,
                    "checkpoint_sha256": f"{index:064d}",
                    "required_incomplete": ["reddit:r/rstats"] if index == 0 else [],
                }
                return batch

            with (
                patch("capture_webr_community.check_hdd"),
                patch("capture_webr_community.capture_batch", side_effect=capture) as collect,
                patch("capture_webr_community.verify_batch", side_effect=batches.__getitem__),
            ):
                first = capture_daily(root, Path("config.yaml"), 7, 0.5)
                marker = root / first["day"] / "completed.json"
                self.assertFalse(marker.exists())
                self.assertEqual(first["required_incomplete"], ["reddit:r/rstats"])

                complete = capture_daily(root, Path("config.yaml"), 7, 0.5)
                # Recover a capture sealed before the daily marker was written.
                marker.unlink()
                recovered = capture_daily(root, Path("config.yaml"), 7, 0.5)
                latest = capture_daily(root, Path("config.yaml"), 7, 0.5)

            self.assertEqual(recovered, complete)
            self.assertEqual(latest, {**complete, "reused": True})
            self.assertEqual(collect.call_count, 2)
            self.assertTrue(marker.is_file())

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

    def test_configured_mastodon_and_workshop_feeds_use_exact_response_capture(self):
        mastodon = {"id": "mastodon:account:ropensci", "type": "mastodon_account",
                    "source_type": "organization_social", "url": "https://example.org/@org.rss"}
        events = {"id": "community:posit:events", "type": "rss", "source_type": "workshop_event"}
        api = {"id": "mastodon:account:api-only", "type": "mastodon_account", "source_type": "organization_social"}
        result = scoped_config({"sources": [mastodon, events, api]}, frozenset({events["id"]}))
        self.assertEqual(result["sources"], [events, {**mastodon, "public_api_fallback": False}])
        self.assertNotIn("public_api_fallback", mastodon)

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
