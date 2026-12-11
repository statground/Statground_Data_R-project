import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from backfill_r_community_jsonl_to_clickhouse import verify_rss_archive
from collect_r_sources import make_external_id


class RSSRecoveryArchiveTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        for subdirectory in ("inbound", "l0", "l1"):
            (self.root / subdirectory).mkdir()

        link = "https://example.org/p/1"
        xml = f"""<rss version="2.0"><channel><item>
        <guid isPermaLink="false">ecology-1</guid><link>{link}</link><title>Plant diversity</title>
        <pubDate>Sat, 24 Oct 2026 16:00:00 GMT</pubDate>
        </item></channel></rss>""".encode()
        digest = hashlib.sha256(xml).hexdigest()
        capture_id = "57c9f325-9700-4579-b82d-2098770814a0"
        source = "community:ecology"
        url = "https://example.org/ecology.xml"
        self.object_path = self.root / "l0" / f"{digest}.xml"
        self.object_path.write_bytes(xml)
        receipt = {
            "schema": "webr.rss_capture.v1",
            "rss_capture_id": capture_id,
            "rss_payload_sha256": digest,
            "source_id": source,
            "url": url,
            "status": 200,
            "object_path": f"l0/{digest}.xml",
        }
        (self.root / "inbound" / f"{capture_id}.json").write_text(json.dumps(receipt))
        self.item = {
            "external_id": make_external_id(source, "ecology-1"),
            "source_id": source,
            "canonical_url": link,
            "title": "Plant diversity",
            "published_at": "2026-10-24T16:00:00Z",
            "raw": {
                "collector": "rss",
                "feed_url": url,
                "entry_id": "ecology-1",
                "link": link,
                "rss_capture_id": capture_id,
                "rss_payload_sha256": digest,
            },
        }
        self.write_rows()

    def write_rows(self):
        payload = (json.dumps(self.item) + "\n").encode()
        (self.root / "l1" / "latest.jsonl").write_bytes(payload)
        manifest = {
            "period_kst": ["2026-10-24", "2026-10-26"],
            "l1_sha256": hashlib.sha256(payload).hexdigest(),
            "l1_rows": 1,
            "inbound_receipts": 1,
            "l0_payloads": 1,
        }
        (self.root / "coverage.json").write_text(json.dumps(manifest))

    def test_coverage_uses_publication_day_in_seoul(self):
        proof = verify_rss_archive(self.root)
        self.assertEqual(proof["l1_rows"], 1)
        self.assertEqual(proof["days_with_candidates"], 1)
        self.assertEqual(proof["dates_without_candidates"], ["2026-10-24", "2026-10-26"])

    def test_rejects_changed_original_object(self):
        self.object_path.write_bytes(b"<rss/>")
        with self.assertRaisesRegex(ValueError, "original feed object hash mismatch"):
            verify_rss_archive(self.root)

    def test_rejects_rows_from_a_different_source_than_the_receipt(self):
        self.item["source_id"] = "community:some-other-source"
        self.write_rows()
        with self.assertRaisesRegex(ValueError, "source receipt mismatch"):
            verify_rss_archive(self.root)

    def test_rejects_changed_publication_time_with_resealed_manifest(self):
        self.item["published_at"] = "2026-10-25T16:00:00Z"
        self.write_rows()
        with self.assertRaisesRegex(ValueError, "does not match the captured feed"):
            verify_rss_archive(self.root)
