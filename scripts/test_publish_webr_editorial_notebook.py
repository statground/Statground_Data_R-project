import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import publish_webr_editorial_notebook as publisher


class EditorialPublicationTest(unittest.TestCase):
    def test_first_insert_requires_matching_testgo(self):
        row = {"uuid": "same-id"}
        with (patch.object(publisher, "readback", return_value=False),
              patch.object(publisher, "require_testgo", side_effect=ValueError("testgo failed")),
              patch.object(publisher, "insert_json_each_row") as insert):
            with self.assertRaisesRegex(ValueError, "testgo failed"):
                publisher.register({}, row, True)
            insert.assert_not_called()

    def test_first_insert_follows_matching_testgo(self):
        row = {"uuid": "same-id"}
        events = []
        with (patch.object(publisher, "readback", side_effect=[False, True]),
              patch.object(publisher, "require_testgo", side_effect=lambda _: events.append("testgo")),
              patch.object(publisher, "insert_json_each_row", side_effect=lambda *_: events.append("insert"))):
            self.assertEqual(publisher.register({}, row, True), "registered")
        self.assertEqual(events, ["testgo", "insert"])

    def test_testgo_reader_rejects_different_r_output(self):
        row = {"uuid_share": "same-id", "title": "Notebook", "description": "Details",
               **{name: "[]" for name in publisher.FIELDS}}
        item = {"title": row["title"], "description": row["description"],
                **{name: [] for name in publisher.FIELDS}}
        response = {"ok": True, "can_edit": False, "item": item}
        with patch.object(publisher, "public_response", side_effect=lambda *_: json.dumps(response)):
            self.assertTrue(publisher.notebook_reader_matches(publisher.TESTGO, row))
            item["data_rcode_result"] = [{"id": 1, "output": "different output"}]
            self.assertFalse(publisher.notebook_reader_matches(publisher.TESTGO, row))

    def test_notebook_detail_metadata_must_match_the_approved_item(self):
        path = "/webr/notebook/view/same-id/"
        origin = publisher.PUBLIC_ORIGINS[1]
        canonical = publisher.PUBLIC_CANONICAL + path
        row = {"title": "Counting & Comparing"}
        title = "Counting &amp; Comparing | Web-R Notebook"
        head = f"""<head><title>{title}</title>
            <link rel="canonical" href="{canonical}"><meta property="og:url" content="{canonical}">
            <meta property="og:title" content="{title}"><meta name="twitter:title" content="{title}">
            <meta name="description" content="Compare three groups.">
            <meta property="og:description" content="Compare three groups.">
            <meta name="twitter:description" content="Compare three groups."></head>"""
        variants = (
            (head, True),
            (head.replace(title, "Web-R Notebook", 1), False),
            (head.replace(f'property="og:title" content="{title}"',
                          'property="og:title" content="Another Notebook"'), False),
            (head.replace(canonical, origin + path), False),
            ('<head><title>Web-R Notebook</title></head><h1>Counting &amp; Comparing</h1>', False),
        )
        for html, expected in variants:
            with self.subTest(expected=expected), patch.object(publisher, "public_response", return_value=html.encode()) as read:
                self.assertEqual(publisher.public_notebook_metadata(origin, row, path), expected)
                read.assert_called_once_with(origin + path)

    def test_native_receipt_is_retried_until_publicly_visible(self):
        slug = "2026-12-13-centenarian-rankings"
        blob = "a" * 40
        filename = publisher.READY + slug + ".zip"
        request = {"id": slug}
        row = {"uuid": "existing-notebook"}
        outputs = {
            ("remote", "get-url", "origin"): f"git@github.com:{publisher.SOURCE}.git".encode(),
            ("rev-parse", f"refs/remotes/origin/{publisher.BRANCH}"): b"feed",
            ("rev-parse", "refs/remotes/origin/main"): b"main",
            ("ls-tree", "-rz", "feed", "--", publisher.READY): f"100644 blob {blob}\t{filename}\0".encode(),
            ("cat-file", "-s", blob): b"3",
            ("cat-file", "blob", blob): b"zip",
            ("ls-tree", "--name-only", "main", "--", publisher.REQUESTS + slug + ".json"): b"present",
            ("show", f"main:{publisher.REQUESTS}{slug}.json"): json.dumps(request).encode(),
        }

        def repository(_repo, *arguments):
            return b"" if arguments[0] == "fetch" else outputs[arguments]

        visible = {"detail": True, "search": True, "sitemap": True}
        pending = {**visible, "sitemap": False}
        with TemporaryDirectory() as directory:
            state = Path(directory)
            receipt = state / (slug + ".json")
            receipt.write_text(json.dumps({"status": "already_registered", "blob": blob}))
            with (patch.object(publisher, "git", side_effect=repository),
                  patch.object(publisher, "load_bundle", return_value=(request, {}, None)),
                  patch.object(publisher, "native_row", return_value=row),
                  patch.object(publisher, "readback", return_value=True),
                  patch.object(publisher, "insert_json_each_row") as insert,
                  patch.object(publisher, "public_visibility", side_effect=[{"www": pending}, {"www": visible}]) as verify,
                  patch("builtins.print")):
                publisher.reconcile(state, state, {}, True)
                self.assertEqual(json.loads(receipt.read_text())["status"], "pending_public_visibility")
                publisher.reconcile(state, state, {}, True)
                self.assertEqual(json.loads(receipt.read_text())["status"], "published")
                publisher.reconcile(state, state, {}, True)
                self.assertEqual(verify.call_count, 2)
                insert.assert_not_called()

    def test_search_rejects_partial_response_even_with_the_exact_article(self):
        row = {"title": "Notebook"}
        path = "/webr/notebook/view/uuid/"
        response = {"list": {"0": {"title": row["title"], "url": path}}, "partial_sections": ["notebook"]}
        with patch.object(publisher, "public_response", return_value=json.dumps(response)):
            self.assertFalse(publisher.public_search_contains(publisher.PUBLIC_CANONICAL, row, path))

    def test_canonical_sitemap_requires_exactly_one_detail_url(self):
        origin = publisher.PUBLIC_CANONICAL
        path = "/webr/notebook/view/uuid/"
        namespace = 'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'
        index = f"<sitemapindex {namespace}><sitemap><loc>{origin}/sitemap_notebook.xml</loc></sitemap></sitemapindex>"
        entry = f"<url><loc>{origin}{path}</loc></url>"
        for occurrences in (0, 1, 2):
            sitemap = f"<urlset {namespace}>{entry * occurrences}</urlset>"
            with patch.object(publisher, "public_response", side_effect=(index, sitemap)):
                self.assertEqual(publisher.public_sitemap_contains(origin, path), occurrences == 1)


if __name__ == "__main__":
    unittest.main()
