import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

import publish_webr_editorial_notebook as publisher


class EditorialPublicationTest(unittest.TestCase):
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
        row = {"uuid": "same-id"}
        with (patch.object(publisher, "readback", return_value=False),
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

    def test_signed_test_review_is_not_replayed_before_registration(self):
        row = {"uuid": "approved"}
        with (patch.object(publisher, "readback", side_effect=[False, True]),
              patch.object(publisher, "require_testgo") as verify,
              patch.object(publisher, "insert_json_each_row", return_value={}) as insert):
            self.assertEqual(publisher.register({}, row, True, test_verified=True), "registered")
            verify.assert_not_called()
            insert.assert_called_once_with({}, publisher.TABLE, row)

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

    def test_native_receipt_is_retried_until_publicly_visible(self):
        slug = "2026-12-13-centenarian-rankings"
        blob = "a" * 40
        filename = publisher.READY + slug + ".zip"
        request = {"id": slug}
        row = {"uuid": "existing-notebook"}
        outputs = {
            ("remote", "get-url", "origin"): f"git@github.com:{publisher.SOURCE}.git".encode(),
            ("rev-parse", f"refs/notebook-publisher/{publisher.BRANCH}"): b"feed",
            ("rev-parse", "refs/notebook-publisher/main"): b"main",
            ("ls-tree", "-rz", "feed", "--", publisher.READY): f"100644 blob {blob}\t{filename}\0".encode(),
            ("cat-file", "-s", blob): b"3",
            ("cat-file", "blob", blob): b"zip",
            ("ls-tree", "--name-only", "main", "--", publisher.REQUESTS + slug + ".json"): b"present",
            ("show", f"main:{publisher.REQUESTS}{slug}.json"): json.dumps(request).encode(),
        }

        def repository(_repo, *arguments):
            if arguments[0] == "fetch":
                self.assertIn("--refmap=", arguments)
                self.assertIn("--atomic", arguments)
                self.assertTrue(all(":refs/notebook-publisher/" in ref for ref in arguments[-2:]))
                return b""
            return outputs[arguments]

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

    def test_first_page_verifies_the_same_owned_notebook_before_registration(self):
        row = {"title": "Notebook"}
        path = "/webr/notebook/view/uuid/"
        item = {"title": row["title"], "url": path}
        with patch.object(publisher, "public_response", return_value=json.dumps({"list": {"0": item}})) as response:
            self.assertTrue(publisher.public_list_contains(publisher.TESTGO, row, path, page_size=20))
            response.assert_called_once_with(
                publisher.TESTGO + "/blank/ajax_board/get_article_list/",
                {"tag": "notebook", "page": 1, "page_size": 20},
            )
            response.return_value = json.dumps({"list": {"0": item, "1": {**item, "title": "Duplicate"}}})
            self.assertFalse(publisher.public_list_contains(publisher.TESTGO, row, path, page_size=20))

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


if __name__ == "__main__":
    unittest.main()
