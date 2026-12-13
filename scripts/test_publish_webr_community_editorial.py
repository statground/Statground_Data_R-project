import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from export_community_cdn import workshop_event_item, workshop_event_sql
import publish_webr_community_editorial as editorial


class EditorialPublicationTest(unittest.TestCase):
    def setUp(self):
        self.article, self.workshop = editorial.prepared_rows(editorial.approved_selection())

    def test_approved_rows_and_workshop_export(self):
        self.assertEqual((self.article, self.workshop), editorial.prepared_rows(editorial.approved_selection()))
        self.assertEqual(self.article["active"], 1)
        self.assertEqual(len(json.loads(self.article["source_items_json"])), 3)
        self.assertIn(f"source_id = '{editorial.WORKSHOP_SOURCE}'", workshop_event_sql(0))
        public = workshop_event_item(self.workshop, "ko")
        self.assertEqual(public["uuid"], "rconf-user-2027")
        self.assertEqual(public["registration_mode"], "external")
        self.assertEqual(public["canonical_url"], "https://user2027.r-project.org/")
        self.assertEqual(public["venue"], "Centro de Extensión UC, Santiago, Chile")
        self.assertIn("7월 20일부터 23일까지", public["summary"])
        with self.assertRaisesRegex(ValueError, "approved occurrence"):
            workshop_event_item({**self.workshop, "canonical_url": "https://example.org/"}, "ko")

    def test_both_original_reads_precede_writes_and_exact_rows_are_reusable(self):
        with patch.object(editorial, "identity_is_approved", return_value=True), \
                patch.object(editorial, "registered_article", return_value=True), \
                patch.object(editorial, "registered_workshop", side_effect=ValueError("already exists")), \
                patch.object(editorial, "insert_row") as insert:
            with self.assertRaisesRegex(ValueError, "already exists"):
                editorial.register(self.article, self.workshop)
            insert.assert_not_called()
        with patch.object(editorial, "identity_is_approved", return_value=True), \
                patch.object(editorial, "registered_article", return_value=True), \
                patch.object(editorial, "registered_workshop", return_value=True), \
                patch.object(editorial, "verify_workshop_source", return_value=True), \
                patch.object(editorial, "insert_row") as insert:
            editorial.register(self.article, self.workshop)
            insert.assert_not_called()

    def test_only_the_new_exact_rows_are_written(self):
        with patch.object(editorial, "identity_is_approved", return_value=True), \
                patch.object(editorial, "registered_article", side_effect=(False, True)), \
                patch.object(editorial, "registered_workshop", side_effect=(False, True)), \
                patch.object(editorial, "verify_workshop_source", return_value=True), \
                patch.object(editorial, "insert_row") as insert:
            editorial.register(self.article, self.workshop)
            self.assertEqual([invocation.args for invocation in insert.call_args_list], [
                (editorial.RAW_TABLE, self.workshop), (editorial.DIGEST_TABLE, self.article),
            ])

    def test_native_candidate_requires_exact_content(self):
        article = self.article
        row = {"uuid": article["digest_uuid"], "source_id": article["source_id"],
               "title": article["title"], "content": article["summary"]}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "candidate.jsonl"
            path.write_text(json.dumps(row) + "\n")
            editorial.verify_candidate(path, article)
            path.write_text(json.dumps({**row, "content": "changed"}) + "\n")
            with self.assertRaisesRegex(ValueError, "missing"):
                editorial.verify_candidate(path, article)


if __name__ == "__main__":
    unittest.main()
