import hashlib
from datetime import datetime
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

import publish_webr_editorial_notebook as publisher


class EditorialPublicationTest(unittest.TestCase):
    def native_fixture(self):
        slug = "2026-12-12-ozone-fixture"
        meta = {"version": "split-v1", "cell_order": [1, 2]}
        doc = {
            "title": "Ozone", "description": "Missing days",
            "data_markdown": [{"id": 1, "source": "Measured days"}],
            "data_rcode": [{"id": 2, "source": "mean(x)"}],
            "data_rcode_result": [{"id": 2, "output": {"type": "text", "text": "4"}}],
            "data_rpackage": [], "data_meta": meta,
        }
        request = {"id": slug, "schema": "webr.testgo-notebook-request.v1", "commit": "a" * 40,
                   "document_sha256": "c" * 64, "artifact": 9}
        published = datetime.fromisoformat("2026-12-12T09:30:00+09:00")
        existing = {**publisher.native_row(request, doc, published), "revision_sha256": "b" * 64}
        variants = {
            code: {"title": f"Ozone {code}", "description": f"Missing days {code}",
                   "markdown": [{"id": 1, "source": f"Measured days {code}"}], "chart_alt": {}}
            for code in publisher.SUPPORTED_LANGUAGES
        }
        editions = {"schema": publisher.LOCALE_SCHEMA, "source_sha256": "d" * 64,
                    "source_language": "ko", "variants": variants}
        candidate = publisher.native_row({**request, "commit": "9" * 40},
                                        {**doc, "data_meta": {**meta, "editorial_locales": editions}}, published)
        candidate["updated_log"] = publisher.encode({
            **json.loads(candidate["updated_log"]),
            publisher.LOCALE_BASE: publisher.notebook_source_sha256(existing),
            publisher.PREVIOUS_LOCALES: publisher.notebook_locales_sha256(existing),
        })
        return existing, candidate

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
    def test_signed_owned_proof_is_bound_to_the_exact_approved_request(self):
        key = Ed25519PrivateKey.generate()
        public_key = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
        request = publisher.OWNED_REQUEST
        slug = request["id"]
        proof = {
            "schema": "webr.owned-notebook-testgo-proof.v1",
            "request": request,
            "scope": "live-test",
            "url": f"{publisher.TESTGO}/webr/notebook/view/{publisher.OWNED_UUID}/",
            "checks": publisher.OWNED_CHECKS,
            "test_receipt_sha256": "a" * 64,
            "verified_at": "2026-12-14T22:00:00+09:00",
        }

        def signed(payload):
            return {**payload, "signature": key.sign(publisher.encode(payload).encode("utf-8")).hex()}

        with patch.object(publisher, "OWNED_PUBLIC_KEY", public_key):
            publisher.check_owned_proof(request, slug, signed(proof))
            with self.assertRaisesRegex(ValueError, "outside the approved"):
                publisher.check_owned_proof({**request, "commit": "f" * 40}, slug, signed(proof))
            with self.assertRaisesRegex(ValueError, "invalid signed"):
                publisher.check_owned_proof(request, slug, {**signed(proof), "scope": "fixture"})
            with self.assertRaisesRegex(ValueError, "differs from approved"):
                publisher.check_owned_proof(request, slug, signed({**proof, "checks": ["detail"]}))

    def test_first_insert_requires_matching_testgo(self):
        row, _ = self.native_fixture()
        with (patch.object(publisher, "current_revision", return_value=None),
              patch.object(publisher, "require_testgo", side_effect=ValueError("testgo failed")),
              patch.object(publisher, "insert_json_each_row") as insert):
            with self.assertRaisesRegex(ValueError, "testgo failed"):
                publisher.register({}, row, True)
            insert.assert_not_called()

    def test_standing_owned_authority_binds_job_and_manifest(self):
        slug = "2026-12-16-reviewed-example"
        key = Ed25519PrivateKey.generate()
        public_key = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
        manifest = {
            "schema": "owned-publication.artifact.v1", "repository": publisher.SOURCE,
            "request_hash": "a" * 64, "commit_sha": "b" * 40, "archive_root": slug,
            "artifact_sha256": "c" * 64, "files": {"notebook-document.json": "d" * 64},
        }
        encoded_manifest = publisher.encode(manifest).encode()
        request = {
            "schema": publisher.OWNED_SCHEMA, "id": slug, "pr": 7, "commit": "b" * 40,
            "job_id": "a" * 64, "archive_sha256": "c" * 64, "document_sha256": "d" * 64,
            "manifest_sha256": hashlib.sha256(encoded_manifest).hexdigest(),
            "published_at": "2026-12-16T09:30:00+09:00",
        }
        payload = {
            "schema": "webr.owned-notebook-testgo-proof.v1", "request": request, "scope": "live-test",
            "url": f"{publisher.TESTGO}/webr/notebook/view/{publisher.notebook_identity(slug)}/",
            "checks": publisher.OWNED_CHECKS, "test_receipt_sha256": "e" * 64,
            "verified_at": "2026-12-16T09:31:00+09:00",
        }
        proof = {**payload, "signature": key.sign(publisher.encode(payload).encode()).hex()}
        with patch.object(publisher, "OWNED_SERVER_PUBLIC_KEY", public_key):
            publisher.check_owned_proof(request, slug, proof)
            publisher.check_owned_manifest(request, encoded_manifest)
            with self.assertRaisesRegex(ValueError, "differs from approved"):
                publisher.check_owned_proof({**request, "pr": 8}, slug, proof)
            with self.assertRaisesRegex(ValueError, "invalid owned Notebook request"):
                publisher.check_owned_proof({**request, "published_at": "2026-12-16T09:29:00+09:00"}, slug, proof)
            with self.assertRaisesRegex(ValueError, "manifest differs"):
                publisher.check_owned_manifest({**request, "job_id": "f" * 64}, encoded_manifest)
            original = "f" * 64
            backfill = {**request, "operation": publisher.LOCALE_OPERATION, publisher.LOCALE_BASE: original,
                        publisher.PREVIOUS_LOCALES: "0" * 64}
            backfill_proof = {**payload, "request": backfill}
            backfill_proof["signature"] = key.sign(publisher.encode(backfill_proof).encode()).hex()
            publisher.check_owned_proof(backfill, slug, backfill_proof)
            with self.assertRaisesRegex(ValueError, "differs from approved"):
                publisher.check_owned_proof({**backfill, publisher.LOCALE_BASE: "0" * 64}, slug, backfill_proof)

    def test_first_insert_follows_matching_testgo(self):
        row, _ = self.native_fixture()
        events = []
        with (patch.object(publisher, "current_revision", side_effect=[None, row]),
              patch.object(publisher, "require_testgo", side_effect=lambda _: events.append("testgo")),
              patch.object(publisher, "insert_json_each_row", side_effect=lambda *_: events.append("insert"))):
            self.assertEqual(publisher.register({}, row, True), "registered")
        self.assertEqual(events, ["testgo", "insert"])

    def test_existing_id_only_updates_locales_after_testgo_and_once_on_retry(self):
        existing, row = self.native_fixture()
        localized = {**existing, "data_meta": row["data_meta"]}
        with (patch.object(publisher, "current_revision", side_effect=[existing, existing, localized, localized]),
              patch.object(publisher, "require_testgo") as gate,
              patch.object(publisher, "append_locale_revision") as append,
              patch.object(publisher, "insert_json_each_row") as insert):
            self.assertEqual(publisher.register({}, row, False), "ready_to_localize")
            gate.assert_not_called()
            append.assert_not_called()
            self.assertEqual(publisher.register({}, row, True), "registered")
            self.assertEqual(publisher.register({}, row, True), "already_registered")
            gate.assert_called_once_with(row)
            append.assert_called_once_with({}, row, existing)
            insert.assert_not_called()

    def test_existing_locale_revision_rejects_original_changes_or_failed_testgo(self):
        existing, row = self.native_fixture()
        candidates = (
            {**row, "title": "changed manuscript"},
            {**row, "data_rcode_result": "[]"},
            {**row, "data_meta": publisher.encode({"version": "split-v1"})},
        )
        with (patch.object(publisher, "current_revision", return_value=existing),
              patch.object(publisher, "require_testgo", side_effect=ValueError("testgo failed")) as gate,
              patch.object(publisher, "append_locale_revision") as append):
            for candidate in candidates:
                with self.assertRaisesRegex(ValueError, "conflicting|only receive verified locales"):
                    publisher.register({}, candidate, True)
            gate.assert_not_called()
            with self.assertRaisesRegex(ValueError, "testgo failed"):
                publisher.register({}, row, True)
            append.assert_not_called()

    def test_locale_backfill_never_creates_a_new_identity_or_uses_unsigned_revision(self):
        existing, row = self.native_fixture()
        unsigned = {**row, "updated_log": existing["updated_log"]}
        with (patch.object(publisher, "current_revision", side_effect=[None, existing]),
              patch.object(publisher, "insert_json_each_row") as insert,
              patch.object(publisher, "append_locale_revision") as append):
            with self.assertRaisesRegex(ValueError, "does not match the existing"):
                publisher.register({}, row, True)
            with self.assertRaisesRegex(ValueError, "require a signed"):
                publisher.register({}, unsigned, True)
        insert.assert_not_called()
        append.assert_not_called()

    def test_late_replay_cannot_overwrite_more_recent_locale_content(self):
        existing, candidate = self.native_fixture()
        newer_meta = json.loads(candidate["data_meta"])
        newer_meta["editorial_locales"]["variants"]["en"]["title"] = "Newer approved title"
        newer = {**existing, "data_meta": publisher.encode(newer_meta)}
        with (patch.object(publisher, "current_revision", return_value=newer),
              patch.object(publisher, "require_testgo") as testgo,
              patch.object(publisher, "append_locale_revision") as append):
            with self.assertRaisesRegex(ValueError, "older published language revision"):
                publisher.register({}, candidate, True)
        testgo.assert_not_called()
        append.assert_not_called()

    def test_locale_revision_refuses_withdrawn_rows_and_checks_ambiguous_insert(self):
        existing, row = self.native_fixture()
        withdrawn = {**existing, "updated_log": '{"action":"delete"}'}
        with (patch.object(publisher, "current_revision", return_value=withdrawn),
              patch.object(publisher, "append_locale_revision") as append):
            with self.assertRaisesRegex(ValueError, "withdrawn"):
                publisher.register({}, row, True)
            append.assert_not_called()

        updated = {**existing, "data_meta": row["data_meta"]}
        with (patch.object(publisher, "current_revision", side_effect=[existing, updated]),
              patch.object(publisher, "require_testgo"),
              patch.object(publisher, "clickhouse_json_each_row", side_effect=SystemExit("transport")) as sql):
            self.assertEqual(publisher.register({}, row, True), "registered")
            sql.assert_called_once()
            self.assertEqual(sql.call_args.args[0]["WEBR_NOTEBOOK_DAILY_READ_ATTEMPTS"], "1")
            self.assertIn("current_count = 1 AND revision_sha256 =", sql.call_args.args[1])
        with (patch.object(publisher, "current_revision", side_effect=[existing, existing]),
              patch.object(publisher, "require_testgo"), patch.object(publisher, "append_locale_revision")):
            with self.assertRaisesRegex(RuntimeError, "without matching native readback"):
                publisher.register({}, row, True)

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
        request = {"id": slug, "pr": 4, "commit": "b" * 40}
        row, _ = self.native_fixture()
        outputs = {
            ("remote", "get-url", "origin"): f"git@github.com:{publisher.SOURCE}.git".encode(),
            ("rev-parse", f"refs/remotes/origin/{publisher.BRANCH}"): b"feed",
            ("rev-parse", "refs/remotes/origin/main"): b"main",
            ("ls-tree", "-rz", "feed", "--", publisher.READY): f"100644 blob {blob}\t{filename}\0".encode(),
            ("cat-file", "-s", blob): b"3",
            ("cat-file", "blob", blob): b"zip",
            ("ls-tree", "--name-only", "main", "--", publisher.REQUESTS + slug + ".json"): b"present",
            ("show", f"main:{publisher.REQUESTS}{slug}.json"): json.dumps(request).encode(),
            ("ls-remote", "origin", "refs/pull/4/head"): f"{request['commit']} refs/pull/4/head\n".encode(),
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
                  patch.object(publisher, "current_revision", return_value=row) as native,
                  patch.object(publisher, "insert_json_each_row") as insert,
                  patch.object(publisher, "public_visibility", side_effect=[{"www": pending}, {"www": visible}]) as verify,
                  patch("builtins.print") as output):
                pull = ("ls-remote", "origin", "refs/pull/4/head")
                original_head = outputs[pull]
                outputs[pull] = f"{'e' * 40} refs/pull/4/head\n".encode()
                with self.assertRaisesRegex(ValueError, "require retry"):
                    publisher.reconcile(state, state, {}, True)
                native.assert_not_called()
                insert.assert_not_called()
                self.assertEqual(json.loads(output.call_args.args[0])["error"], "Notebook publication source head changed")
                outputs[pull] = original_head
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

    def test_localized_notebook_list_checks_the_existing_page_and_every_edition(self):
        _, row = self.native_fixture()
        path = f"/webr/notebook/view/{row['uuid_share']}/"
        variants = json.loads(row["data_meta"])["editorial_locales"]["variants"]
        ordinary = {"url": "/other/", "title": "Other Notebook"}

        def response(_url, fields, issue=None):
            language = fields.get("lang")
            if fields["page"] == 1:
                items = [{"url": f"/other/{index}/"} for index in range(50)]
                if issue == "duplicate":
                    items[0] = {"url": path, "title": row["title"]}
            else:
                title = variants[language]["title"] if language else row["title"]
                items = [{"url": path, "title": title}, ordinary]
                if issue == "changed_title" and language == "uk":
                    items[0] = {"url": path, "title": row["title"]}
            return json.dumps({
                "count": {"cnt": 52},
                "list": dict(enumerate(items)),
                "partial": issue == "partial" and language == "uk",
            })

        origin = publisher.TESTGO
        with patch.object(publisher, "public_response", side_effect=response) as read:
            self.assertTrue(publisher.localized_notebook_list_matches(origin, row, path))
            observed = [call.args[1] for call in read.call_args_list]
            self.assertEqual([fields["page"] for fields in observed if fields.get("source_only")], [1, 2])
            self.assertEqual({(fields["lang"], fields["page"]) for fields in observed if "lang" in fields},
                             {(code, 2) for code in publisher.SUPPORTED_LANGUAGES})

        for issue in ("duplicate", "changed_title", "partial"):
            with self.subTest(issue=issue), patch.object(
                    publisher, "public_response", side_effect=lambda url, fields: response(url, fields, issue)):
                self.assertFalse(publisher.localized_notebook_list_matches(origin, row, path))

    def test_locale_registration_halts_when_testgo_list_is_missing(self):
        existing, candidate = self.native_fixture()
        with (patch.object(publisher, "current_revision", return_value=existing),
              patch.object(publisher, "public_response", return_value=b"ready"),
              patch.object(publisher, "notebook_reader_matches", return_value=True),
              patch.object(publisher, "public_search_contains", return_value=True),
              patch.object(publisher, "public_sitemap_contains", return_value=True),
              patch.object(publisher, "localized_notebook_reader_matches", return_value=True),
              patch.object(publisher, "localized_notebook_search_matches", return_value=True),
              patch.object(publisher, "localized_notebook_list_matches", return_value=False),
              patch.object(publisher, "append_locale_revision") as append):
            with self.assertRaisesRegex(ValueError, "before registration: list"):
                publisher.register({}, candidate, True)
            append.assert_not_called()

    def test_first_registration_halts_when_testgo_list_is_missing(self):
        row, _ = self.native_fixture()
        with (patch.object(publisher, "current_revision", return_value=None),
              patch.object(publisher, "public_response", return_value=b"ready"),
              patch.object(publisher, "public_list_contains", return_value=False) as read_list,
              patch.object(publisher, "insert_json_each_row") as insert):
            with self.assertRaisesRegex(ValueError, "before registration: list$"):
                publisher.register({}, row, True)
            read_list.assert_called_once_with(
                publisher.TESTGO, row, f"/webr/notebook/view/{row['uuid_share']}/",
                page_size=20, source_only="true",
            )
            insert.assert_not_called()

    def test_localized_title_search_uses_same_detail_url_in_all_languages(self):
        _, row = self.native_fixture()
        path = f"/webr/notebook/view/{row['uuid_share']}/"
        calls = []
        wrong = None

        def response(_url, fields):
            code = fields["lang"]
            calls.append(code)
            entry = {"title": fields["txt_search"], "url": path if code != wrong else "/different/"}
            return json.dumps({"list": {"0": entry}})

        with patch.object(publisher, "public_response", side_effect=response):
            self.assertTrue(publisher.localized_notebook_search_matches(publisher.TESTGO, row, path))
            self.assertEqual(set(calls), set(publisher.SUPPORTED_LANGUAGES))
            wrong = "ru"
            self.assertFalse(publisher.localized_notebook_search_matches(publisher.TESTGO, row, path))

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
