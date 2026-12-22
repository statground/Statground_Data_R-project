import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import export_community_cdn as exporter
from webr_community_candidate_preview import public_rows, stage_preview


GENERATION = "2026-12-23 01:52:11.123456"
PARENT = {"generation": "2026-12-22 11:21:34.979396"}


def source_row(**changes):
    row = {field: "" for field in exporter.GENERATION_ROW_FIELDS}
    row.pop("published_at")
    row.pop("deduped_item_count")
    row.update(uuid="b494a6e0-2428-241f-060a-d1bb814646d3", source="rcommunity", category_url="rcommunity",
               title="한국어 원고", created_at="2026-12-22 18:10:21.123456", updated_at=None, cnt_read="7",
               article_active=1, user_blocked=0, user_active=1, tombstone=0, is_secret=0, language_code="ko",
               withdrawal_revision=1, account_authority_revision=3, category_authority_revision=4,
               file_url="this snapshot-only field is not a CDN operand")
    return row | changes


class CommunityCandidatePreviewTest(unittest.TestCase):
    def test_projected_rows_have_only_the_exporter_fields_and_exact_local_timestamps(self):
        rows = public_rows([source_row(), source_row(user_blocked=1), source_row(tombstone=1),
                            source_row(article_active=0), source_row(user_active=0), source_row(language_code="en"),
                            source_row(category_url="free")])
        row, = rows
        self.assertEqual(set(row), exporter.GENERATION_ROW_FIELDS)
        self.assertEqual(row["published_at"], "2026-12-22 18:10:21")
        self.assertEqual(row["updated_at"], "")
        self.assertEqual(row["deduped_item_count"], 7)
        self.assertEqual(exporter.generation_community_item(row, "ko")["title"], "한국어 원고")
        with self.assertRaisesRegex(ValueError, "private row"):
            public_rows([source_row(is_secret=1, user_blocked=1)])

    def test_preview_preserves_source_and_parent_and_refuses_changed_rows_or_live_export(self):
        candidate = SimpleNamespace(generation=GENERATION, previous_generation=PARENT["generation"],
                                    source_sha256="a" * 64,
                                    rows=(source_row(), source_row(user_blocked=1)))
        breakdown = {"counts": {"visible": 1, "cdn_visible": 1}}
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "preview"
            receipt = stage_preview(root, candidate, breakdown, PARENT)
            stored = exporter.load_candidate_json(root / "preview.json", 65536, owner_only=True)
            rows = exporter.load_generation_rows_file(root / "public-rows.jsonl")
            self.assertEqual(stored, receipt)
            self.assertIs(receipt["candidate_loaded"], False)
            with self.assertRaisesRegex(ValueError, "already exists"):
                stage_preview(root, candidate, breakdown, PARENT)
            tampered = [rows[0] | {"title": "changed"}]
            with self.assertRaisesRegex(SystemExit, "public rows or counts"):
                exporter.verify_candidate_preview(GENERATION, PARENT, receipt["parent_sha256"], receipt, tampered)
            with self.assertRaisesRegex(SystemExit, "active parent"):
                exporter.verify_candidate_preview(GENERATION, PARENT, "b" * 64, receipt, rows)
            with self.assertRaisesRegex(SystemExit, "loader receipt does not identify"):
                exporter.verify_candidate_evidence({"generation": GENERATION}, rows, receipt, {})
            with patch("sys.argv", ["export_community_cdn", "--generation", GENERATION,
                                    "--candidate-preview", str(root / "preview.json"), "--locale-parent", "parent.json"]):
                with self.assertRaisesRegex(SystemExit, "preview requires a dry run"):
                    exporter.main()


if __name__ == "__main__":
    unittest.main()
