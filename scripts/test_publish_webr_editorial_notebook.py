import hashlib
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from zipfile import ZipFile

import publish_webr_editorial_notebook as publisher


class EditorialPublicationTest(unittest.TestCase):
    def test_protected_preview_checks_locales_against_compiled_source(self):
        slug = "2026-12-16-localized-preview"
        locales = {"variants": {"en": {"title": "Verified title"}}}
        compiled = {"id": slug, "title": "제목", "description": "설명", "required_packages": [], "cells": [],
                    "locales": locales}
        timestamp = "2026-12-16T09:30:00+09:00"
        for editorial_locales in (locales, {"variants": {}}, None):
            with self.subTest(editorial_locales=editorial_locales):
                meta = {"version": "split-v1"}
                if editorial_locales is not None:
                    meta["editorial_locales"] = editorial_locales
                original = {"schema": "webr.editorial-preview.v1", "id": slug, "title": compiled["title"],
                            "data_meta": meta, "data_markdown": [], "data_rcode": [], "data_rcode_result": [],
                            "data_rpackage": []}
                document = json.dumps(original).encode()
                preview = BytesIO()
                with ZipFile(preview, "w") as bundle:
                    bundle.writestr(f"{slug}/input.json", json.dumps(compiled))
                    bundle.writestr(f"{slug}/notebook-document.json", document)
                    bundle.writestr(f"{slug}/result.json", '{"r_results":[]}')
                archive = preview.getvalue()
                request = {"id": slug, "published_at": timestamp, "archive_sha256": hashlib.sha256(archive).hexdigest(),
                           "document_sha256": hashlib.sha256(document).hexdigest()}
                prepared = {**original, "created_at": timestamp, "description": compiled["description"]}
                if editorial_locales == locales:
                    self.assertEqual(publisher.check_preview(request, compiled, prepared, archive)[1], prepared)
                else:
                    with self.assertRaisesRegex(ValueError, "localized text"):
                        publisher.check_preview(request, compiled, prepared, archive)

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

    def test_localized_readback_requires_all_editions_and_matches_shared_outputs(self):
        variants = {code: {"title": f"Title {code}", "description": f"Description {code}",
                           "markdown": [{"id": 1, "source": f"Body {code}"}], "chart_alt": {"2": f"Chart {code}"}}
                    for code in publisher.SUPPORTED_LANGUAGES}
        result = [{"id": 2, "output": {"type": "image", "src": "source-result"}}]
        row = {"uuid_share": "same-id", "title": "Source", "description": "Source description",
               **{field: "[]" for field in publisher.FIELDS}, "data_rcode_result": json.dumps(result)}
        row["data_meta"] = json.dumps({"version": "split-v1", "editorial_locales": {"variants": variants}})
        wrong = None

        def response(_url, fields):
            language = fields["lang"]
            variant = variants[language]
            item = {**{field: json.loads(row[field]) for field in publisher.FIELDS},
                    "title": variant["title"], "description": variant["description"],
                    "data_markdown": variant["markdown"], "data_meta": {
                        "version": "split-v1", "editorial_locale": language, "editorial_chart_alt": variant["chart_alt"],
                    }}
            if language == wrong:
                item["data_rcode_result"] = []
            return json.dumps({"ok": True, "can_edit": False, "item": item})

        with patch.object(publisher, "public_response", side_effect=response) as read:
            self.assertTrue(publisher.localized_notebook_reader_matches(publisher.TESTGO, row))
            self.assertEqual({call.args[1]["lang"] for call in read.call_args_list},
                             set(publisher.SUPPORTED_LANGUAGES))
            wrong = "uk"
            self.assertFalse(publisher.localized_notebook_reader_matches(publisher.TESTGO, row))
            variants.pop("uk")
            row["data_meta"] = json.dumps({"editorial_locales": {"variants": variants}})
            self.assertFalse(publisher.localized_notebook_reader_matches(publisher.TESTGO, row))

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

    def test_localized_search_requires_the_exact_title_and_single_id_for_each_language(self):
        path = "/webr/notebook/view/uuid/"
        variants = {code: {"title": f"Title in {code}"} for code in publisher.SUPPORTED_LANGUAGES}
        row = {"title": "Original", "data_meta": json.dumps({"editorial_locales": {"variants": variants}})}

        def response(_url, fields, *, duplicate=False):
            language = fields["lang"]
            self.assertEqual(fields["txt_search"], variants[language]["title"])
            items = {"0": {"url": path, "title": variants[language]["title"]}}
            if duplicate and language == "ru":
                items["1"] = {"url": path, "title": row["title"]}
            return json.dumps({"ok": True, "list": items}).encode()

        with patch.object(publisher, "public_response", side_effect=response) as read:
            self.assertTrue(publisher.notebook_title_search_matches(publisher.TESTGO, row, path))
            self.assertEqual(read.call_count, len(variants))
        with patch.object(publisher, "public_response", side_effect=lambda *args: response(*args, duplicate=True)):
            self.assertFalse(publisher.notebook_title_search_matches(publisher.TESTGO, row, path))

    def test_canonical_sitemap_requires_exactly_one_detail_url(self):
        origin = publisher.PUBLIC_CANONICAL
        path = "/webr/notebook/view/uuid/"
        namespace = 'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'
        index = f"<sitemapindex {namespace}><sitemap><loc>{origin}/sitemap_notebook.xml</loc></sitemap></sitemapindex>"
        entry = f"<url><loc>{origin}{path}</loc></url>"
        for occurrences in (0, 1, 2):
            sitemap = f"<urlset {namespace}>{entry * occurrences}</urlset>"
            with patch.object(publisher, "public_response", side_effect=(index.encode(), sitemap.encode())):
                self.assertEqual(publisher.public_sitemap_contains(origin, path), occurrences == 1)

    def test_localized_sitemap_requires_reciprocal_group_and_one_canonical_host(self):
        origin = publisher.TESTGO
        public_origin = publisher.PUBLIC_CANONICAL
        path = "/webr/notebook/view/uuid/"
        namespace = ('xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" '
                     'xmlns:xhtml="http://www.w3.org/1999/xhtml"')
        index = f"<sitemapindex {namespace}><sitemap><loc>{origin}/sitemap_notebook.xml</loc></sitemap></sitemapindex>"
        languages = publisher.SUPPORTED_LANGUAGES
        variants = {code: path if code == "ko" else f"{path}?lang={code}" for code in languages}
        variants["x-default"] = path

        def entry(code, host, omitted=None):
            links = "".join(f'<xhtml:link rel="alternate" hreflang="{lang}" href="{host}{relative}"/>'
                            for lang, relative in variants.items() if lang != omitted)
            return f"<url><loc>{host}{variants[code]}</loc>{links}</url>"

        for broken in (None, "missing-edition", "missing-link", "mixed-origin"):
            with self.subTest(broken=broken):
                entries = [entry(code, public_origin if broken == "mixed-origin" and code == "en" else origin,
                                 "x-default" if broken == "missing-link" and code == "en" else None)
                           for code in languages if not (broken == "missing-edition" and code == "en")]
                body = f"<urlset {namespace}>{''.join(entries)}</urlset>"
                with patch.object(publisher, "public_response", side_effect=(index.encode(), body.encode())):
                    self.assertEqual(publisher.public_sitemap_contains(origin, path, languages), broken is None)


if __name__ == "__main__":
    unittest.main()
