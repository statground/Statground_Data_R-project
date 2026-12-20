import base64
import hashlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

import verify_community_generation_cdn as verifier
from export_community_cdn import (
    GENERATION_MANIFEST_SCHEMA,
    GENERATION_PROOF_SCHEMA,
    encrypt_document,
    go_canonical_json_bytes,
)


class FakeResponse:
    def __init__(self, url: str, body: bytes, commit: str) -> None:
        self.url = url
        self.body = body
        self.status = 200
        self.offset = 0
        self.headers = {"x-jsd-version": commit, "x-jsd-version-type": "commit"}

    def __enter__(self):  # noqa: ANN001
        return self

    def __exit__(self, *args):  # noqa: ANN002, ANN001
        return False

    def read(self, limit: int) -> bytes:
        chunk = self.body[self.offset:self.offset + limit]
        self.offset += len(chunk)
        return chunk

    def geturl(self) -> str:
        return self.url


class FakeOpener:
    def __init__(self, bodies: dict[str, bytes], commit: str) -> None:
        self.bodies = bodies
        self.commit = commit

    def open(self, request, timeout: int):  # noqa: ANN001
        url = request.full_url
        return FakeResponse(url, self.bodies[url], self.commit)


class CommunityGenerationCDNVerifyTest(unittest.TestCase):
    def test_encrypted_v2_index_and_proof_require_exact_immutable_remote_bytes(self) -> None:
        generation = "2026-09-27 00:00:00.123456"
        uuid = "00000000-0000-0000-0000-000000000001"
        items = {uuid: {"uuid": uuid, "title": "<notice>&", "path": "community/ko/rcommunity/x.json"}}
        proof = {
            "schema": GENERATION_PROOF_SCHEMA,
            "generation": generation,
            "complete": True,
            "item_count": 1,
            "identity_hash": hashlib.sha256(uuid.encode()).hexdigest(),
            "content_hash": hashlib.sha256(go_canonical_json_bytes(items)).hexdigest(),
            "withdrawal_revision": 1,
            "account_authority_revision": 2,
            "category_authority_revision": 3,
        }
        manifest = {
            "schema": GENERATION_MANIFEST_SCHEMA,
            "language": "ko",
            **{key: value for key, value in proof.items() if key != "schema"},
            "generated_at": "2026-09-27T00:00:00+00:00",
            "items": items,
        }
        key = b"x" * 32
        path = "community/ko/index.json"
        encrypted = encrypt_document(manifest, key, path, "ko", "")
        nonce = base64.urlsafe_b64decode(encrypted["nonce"] + "==")
        ciphertext = base64.urlsafe_b64decode(encrypted["ciphertext"] + "==")
        self.assertEqual(
            json.loads(AESGCM(key).decrypt(nonce, ciphertext, path.encode())),
            manifest,
        )

        proof_bytes = json.dumps(proof, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        index_bytes = json.dumps(encrypted, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        commit = "a" * 40
        base = f"https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@{commit}"
        proof_url = base + "/community/ko/generation-proof.json"
        index_url = base + "/" + path
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            proof_path = root / "generation-proof.json"
            index_path = root / "index.json"
            proof_path.write_bytes(proof_bytes)
            index_path.write_bytes(index_bytes)
            with mock.patch.object(
                verifier.urllib.request,
                "build_opener",
                return_value=FakeOpener({proof_url: proof_bytes, index_url: index_bytes}, commit),
            ):
                result = verifier.verify(base, proof_path, [(path, index_path)], 1, 0)
            self.assertEqual(result["status"], "verified")
            self.assertEqual(result["asset_count"], 1)
            self.assertEqual(result["proof_sha256"], hashlib.sha256(proof_bytes).hexdigest())

            corrupted_index = index_bytes.replace(b'"ciphertext":"', b'"ciphertext":"X', 1)
            with mock.patch.object(
                verifier.urllib.request,
                "build_opener",
                return_value=FakeOpener({proof_url: proof_bytes, index_url: corrupted_index}, commit),
            ):
                with self.assertRaisesRegex(ValueError, "immutable CDN asset differs"):
                    verifier.verify(base, proof_path, [(path, index_path)], 1, 0)

            corrupted_proof = json.dumps(
                {**proof, "content_hash": "c" * 64}, sort_keys=True, separators=(",", ":")
            ).encode() + b"\n"
            with mock.patch.object(
                verifier.urllib.request,
                "build_opener",
                return_value=FakeOpener({proof_url: corrupted_proof, index_url: index_bytes}, commit),
            ):
                with self.assertRaisesRegex(ValueError, "immutable community proof verification failed"):
                    verifier.verify(base, proof_path, [(path, index_path)], 1, 0)


class WorkshopCompletePreflightTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.key = b'w' * 32
        self.commit = 'b' * 40
        self.base = f'https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@{self.commit}'
        self.items = {}
        self.posts = {}
        for i in range(41):
            identity = f'rconf-source-{i}'
            self.items[identity] = {
                'uuid': identity, 'slug': identity, 'board_key': identity, 'language': 'ko',
                'title': f'공개 Workshop {i}', 'path': f'community/ko/workshop/curated/{identity}.json',
                'base_url': '', 'active': True, 'capacity': 0,
            }
            self.posts[identity] = [{'uuid': f'post-{i}', 'workshop_key': identity, 'title': '공개', 'active': True}]
        self.write_catalog()
        self.proof = self.root / 'generation-proof.json'
        self.proof.write_text(json.dumps({
            'schema': GENERATION_PROOF_SCHEMA, 'generation': '2026-09-27 00:00:00.123456',
            'complete': True, 'item_count': 1, 'identity_hash': 'a' * 64, 'content_hash': 'c' * 64,
            'withdrawal_revision': 1, 'account_authority_revision': 2, 'category_authority_revision': 3,
        }))
        index = self.root / 'community/ko/index.json'
        self.write_document('community/ko/index.json', {'schema': GENERATION_MANIFEST_SCHEMA, 'items': {}})
        self.assets = [('community/ko/index.json', index),
                       ('community/ko/workshop/index.json', self.root / 'community/ko/workshop/index.json')]
        self.refresh_remote()

    def write_document(self, path: str, plain: dict, identity: str = '') -> None:
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(encrypt_document(plain, self.key, path, 'ko', identity), ensure_ascii=False))

    def write_catalog(self) -> None:
        from export_community_cdn import WORKSHOP_CONTENT_SCHEMA, WORKSHOP_MANIFEST_SCHEMA, workshop_export_proof
        for identity, item in self.items.items():
            self.write_document(item['path'], {'schema': WORKSHOP_CONTENT_SCHEMA, 'workshop': item,
                                               'posts': self.posts[identity]}, identity)
        proof = workshop_export_proof(self.items, self.posts)
        self.write_document('community/ko/workshop/index.json', {
            'schema': WORKSHOP_MANIFEST_SCHEMA, 'language': 'ko', 'generated_at': '2026-10-07T00:00:00Z',
            'catalog_token': proof['catalog_token'], 'items': self.items,
        })

    def add_editions(self, uid: str) -> None:
        from community_workshop_editions import workshop_edition_source
        from r_ecosystem_locales import SUPPORTED_LANGUAGES

        item = self.items[uid]
        item['editions'] = {
            'source_sha256': workshop_edition_source(item),
            'variants': {language: {
                'title': f'{language} title', 'summary': f'{language} summary',
                'description': f'<p>{language} body <a href="https://www.r-project.org/">R</a></p>',
            } for language in SUPPORTED_LANGUAGES},
        }

    def test_workshop_vetted_editions_survive_a_new_export_only_for_unchanged_sources(self):
        from community_workshop_editions import retain_workshop_editions
        from owned_publication import Blocked

        kept, changed, removed, first = list(self.items)[:4]
        for uid in (kept, changed, removed):
            self.add_editions(uid)
        self.write_catalog()
        verifier.workshop_inventory(self.root, self.key, self.base)

        def git(*args):
            return subprocess.check_output(['git', '-C', self.root, *args], stderr=subprocess.PIPE, text=True).strip()

        git('init', '-q')
        git('remote', 'add', 'origin', 'https://github.com/statground/web-r_CDN2_community')
        git('add', 'community')
        git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'Active workshop parent')
        revision = git('rev-parse', 'HEAD')
        parent = {'complete': True, 'cdn_base_url': f'https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@{revision}'}
        (self.root / 'community/ko/workshop/index.json').write_text('uncommitted replacement')

        held = self.items[kept]['editions']
        current = {uid: {key: value for key, value in item.items() if key != 'editions'}
                   for uid, item in self.items.items()}
        current[kept]['updated_at'] = '2026-12-21T00:00:00Z'
        current[changed]['description'] = 'New source text'
        current[removed]['active'] = False
        original_fields = {uid: row.copy() for uid, row in current.items()}

        report = retain_workshop_editions(self.root, self.key, parent, current)

        self.assertEqual(report, {'workshop_edition_retained_count': 1,
                                  'workshop_edition_changed_count': 1,
                                  'workshop_edition_removed_count': 1})
        self.assertEqual(current[kept].pop('editions'), held)
        self.assertEqual(current, original_fields)
        current[kept]['editions'] = held
        self.add_editions(first)
        approved = {first: {'uuid': first, 'slug': first, **self.items[first]['editions']}}
        altered = {**current, first: {**current[first], 'board_key': 'new-board'}}
        with self.assertRaisesRegex(Blocked, 'original_changed'):
            retain_workshop_editions(self.root, self.key, parent, altered, selected=approved)
        self.assertNotIn('editions', altered[first])
        report = retain_workshop_editions(self.root, self.key, parent, current, selected=approved)
        self.assertEqual(report['workshop_edition_selected_count'], 1)
        self.assertEqual(current[first]['editions'], self.items[first]['editions'])
        self.assertEqual({k: v for k, v in current[first].items() if k != 'editions'}, original_fields[first])
        self.items = current
        self.write_catalog()
        _, count = verifier.workshop_inventory(self.root, self.key, self.base)
        self.assertEqual(count, len(original_fields))

    def test_workshop_verifier_rejects_incomplete_or_mismatched_editions(self):
        from export_community_cdn import WORKSHOP_CONTENT_SCHEMA

        identity = next(iter(self.items))
        for change in ('missing language', 'source changed', 'unreviewed attributes', 'different detail'):
            with self.subTest(change=change):
                item = self.items[identity]
                item.pop('description', None)
                self.add_editions(identity)
                variants = item['editions']['variants']
                if change == 'missing language':
                    variants.pop('ja')
                elif change == 'source changed':
                    item['description'] = 'Updated original'
                elif change == 'unreviewed attributes':
                    variants['ja']['description'] = '<p class="unexpected">Title</p>'
                self.write_catalog()
                if change == 'different detail':
                    self.write_document(item['path'], {'schema': WORKSHOP_CONTENT_SCHEMA,
                                                        'workshop': {**item, 'editions': {}},
                                                        'posts': self.posts[identity]}, identity)
                with self.assertRaisesRegex(ValueError, 'Workshop edition|Workshop detail'):
                    verifier.workshop_inventory(self.root, self.key, self.base)

    def refresh_remote(self) -> None:
        self.remote = {self.base + '/' + path.relative_to(self.root).as_posix(): path.read_bytes()
                       for path in self.root.rglob('*.json')}
        self.remote[self.base + '/community/ko/generation-proof.json'] = self.proof.read_bytes()

    def run_verify(self, opener=None) -> dict:
        import inspect
        # The same causal fixture runs against the original index-only verifier.
        kwargs = {'workshop_root': self.root, 'workshop_key': self.key} if 'workshop_root' in inspect.signature(verifier.verify).parameters else {}
        with mock.patch.object(verifier.urllib.request, 'build_opener', return_value=opener or FakeOpener(self.remote, self.commit)):
            return verifier.verify(self.base, self.proof, self.assets, 1, 0, **kwargs)

    def test_covers_require_exact_webp_bytes_mime_and_commit(self) -> None:
        cover = b'RIFF0000WEBPworkshop-cover'
        path = f'community/ko/workshop/covers/{hashlib.sha256(cover).hexdigest()}.webp'
        target = self.root / path
        target.parent.mkdir()
        target.write_bytes(cover)
        item = self.items['rconf-source-0']
        item.update(cover_image_path=path, cover_image_alt='A speaker at the Workshop')
        self.write_catalog()
        self.refresh_remote()
        image_url = self.base + '/' + path
        self.remote[image_url] = cover
        class ImageOpener(FakeOpener):
            mode = ''

            def open(self, request, timeout):
                response = super().open(request, timeout)
                if request.full_url == image_url:
                    response.headers['Content-Type'] = 'image/webp'
                    if self.mode == 'mime':
                        response.headers['Content-Type'] = 'application/octet-stream'
                    elif self.mode == 'version':
                        response.headers['x-jsd-version'] = 'f' * 40
                    elif self.mode == 'bytes':
                        response.body += b'changed'
                return response

        opener = ImageOpener(self.remote, self.commit)
        self.run_verify(opener)
        for mode in ('mime', 'version', 'bytes'):
            with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, 'Workshop complete immutable inventory'):
                opener.mode = mode
                self.run_verify(opener)
        target.write_bytes(cover + b'changed')
        with self.assertRaisesRegex(ValueError, 'WebP content address'):
            self.run_verify(opener)

    def test_notebook_display_checks_all_23_committed_objects(self) -> None:
        from export_community_cdn import (
            NOTEBOOK_BOT_UUID, NOTEBOOK_LIST_LOCALE_SCHEMA, community_document_bytes,
        )
        from owned_publication import digest
        from r_ecosystem_locales import SUPPORTED_LANGUAGES

        uid = "00000000-0000-0000-0000-000000000003"
        proof = json.loads(self.proof.read_bytes())
        item = {"uuid": uid, "source": "notebook", "user_uuid": NOTEBOOK_BOT_UUID}
        manifest = {**proof, "schema": GENERATION_MANIFEST_SCHEMA, "items": {uid: item}, "notebook_display": {}}
        for lang in SUPPORTED_LANGUAGES:
            document = {
                "schema": NOTEBOOK_LIST_LOCALE_SCHEMA, "language": lang, "generation": proof["generation"],
                "content_hash": proof["content_hash"],
                "items": {uid: {"title": f"{lang} title", "summary": f"{lang} summary", "source_sha256": "a" * 64}},
            }
            manifest["notebook_display"][lang] = digest(community_document_bytes(document))
            path = f"community/notebook-display/{lang}.json"
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(json.dumps(encrypt_document(document, self.key, path, lang, "")))
        self.write_document("community/ko/index.json", manifest)
        self.refresh_remote()
        receipt = self.run_verify()
        self.assertEqual(receipt["notebook_display_verified_objects"], 23)
        self.assertNotIn("locale_complete", receipt)

        remote_path = self.base + "/community/notebook-display/ru.json"
        original = self.remote[remote_path]
        self.remote[remote_path] = original + b"\n"
        with self.assertRaisesRegex(ValueError, "Notebook display locales complete immutable inventory is unavailable"):
            self.run_verify()

    def test_locale_generation_requires_each_exact_index_and_body_shard(self) -> None:
        from community_locale_cdn import LOCALES, bodies_path, build_documents
        from owned_publication import Blocked, canonical, digest

        uid = 'b494a6e0-2428-241f-060a-d1bb814646d3'
        proof = json.loads(self.proof.read_bytes())
        item = {'uuid': uid, 'source': 'rcommunity', 'category_url': 'rcommunity', 'source_id': 'community:test'}
        manifest = {**proof, 'schema': GENERATION_MANIFEST_SCHEMA, 'items': {uid: item}}
        variants = {locale: {'title': f'Title {locale}', 'summary': f'Summary {locale}', 'body_markdown': 'Body'}
                    for locale in LOCALES}
        hashes = {uid: {locale: digest(canonical(fields)) for locale, fields in variants.items()}}
        article = {'uuid': uid, 'source_id': item['source_id'], 'base_sha256': 'd' * 64,
                   'locales': {'variants': variants}}
        html = {uid: {locale: f'<p>Body {locale}</p>' for locale in LOCALES}}
        with self.assertRaisesRegex(Blocked, 'community_locale_export_parent'):
            build_documents({**manifest, 'items': {}}, [article], html, hashes)
        indexes, documents = build_documents(manifest, [article], html, hashes)
        self.assertEqual(set(indexes), LOCALES)
        self.assertEqual(len(documents), 46)
        self.write_document('community/ko/index.json', {**manifest, 'locale_indexes': indexes})
        for path, (locale, document) in documents.items():
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(json.dumps(encrypt_document(document, self.key, path, locale, '')))
        self.refresh_remote()
        self.assertEqual(self.run_verify()['locale_verified_objects'], 46)

        path = bodies_path('uk', uid[:2])
        corrupt = dict(self.remote)
        corrupt[self.base + '/' + path] += b' '
        with self.assertRaisesRegex(ValueError, 'Community locales complete immutable inventory'):
            self.run_verify(FakeOpener(corrupt, self.commit))

        language, shard = documents[path]
        altered = {**shard, 'items': {uid: '<p>Updated after TEST</p>'}}
        (self.root / path).write_text(json.dumps(encrypt_document(altered, self.key, path, language, '')))
        with self.assertRaisesRegex(ValueError, 'translations do not match their index hash'):
            self.run_verify()

    def test_locale_export_rebinds_all_verified_variants_from_the_active_commit(self) -> None:
        import subprocess

        from community_locale_cdn import LOCALES, bodies_path, build_documents, index_path, retained_locale_documents
        from owned_publication import Blocked, canonical, digest

        kept, changed, withdrawn, fresh = [f"b4000000-0000-0000-0000-{n:012d}" for n in range(1, 5)]
        before_items = {uid: {"uuid": uid, "source": "rcommunity", "category_url": "rcommunity",
                              "source_id": "community:test", "title": f"Original {uid}", "content": "Original body"}
                        for uid in (kept, changed, withdrawn, fresh)}
        variants = {code: {"title": f"Title {code}", "summary": f"Summary {code}", "body_markdown": "Body"}
                    for code in LOCALES}
        hashes = {code: digest(canonical(fields)) for code, fields in variants.items()}

        def documents_for(manifest, ids):
            articles = [{"uuid": uid, "source_id": "community:test", "base_sha256": digest(uid.encode()),
                         "locales": {"variants": variants}} for uid in ids]
            html = {uid: {code: f"<p>{uid} {code}</p>" for code in LOCALES} for uid in ids}
            return build_documents(manifest, articles, html, {uid: hashes for uid in ids})

        def manifest_for(generation, items):
            return {"schema": GENERATION_MANIFEST_SCHEMA, "complete": True, "generation": generation,
                    "item_count": len(items), "identity_hash": digest("\n".join(sorted(items)).encode()),
                    "content_hash": digest(go_canonical_json_bytes(items)), "items": items,
                    "withdrawal_revision": 1, "account_authority_revision": 2, "category_authority_revision": 3}

        def git(*args):
            return subprocess.check_output(["git", "-C", self.root, *args], stderr=subprocess.PIPE).decode().strip()

        before = manifest_for("2026-12-15 00:00:00.123456", before_items)
        indexes, locale_documents = documents_for(before, [kept, changed, withdrawn])
        self.write_document("community/ko/index.json", {**before, "locale_indexes": indexes})
        for path, (language, document) in locale_documents.items():
            dest = self.root / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(json.dumps(encrypt_document(document, self.key, path, language, "")))
        git("init", "-q")
        checkout_origin = "https://github.com/statground/web-r_CDN2_community"
        git("remote", "add", "origin", checkout_origin)
        git("add", "community")
        git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "Known serving parent")
        parent_commit = git("rev-parse", "HEAD")
        parent = {"complete": True, "cdn_base_url": f"https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@{parent_commit}",
                  "cdn_content_hash": before["content_hash"], "cdn_identity_hash": before["identity_hash"],
                  "cdn_item_count": before["item_count"], "generation": before["generation"],
                  **{key: before[key] for key in ("withdrawal_revision", "account_authority_revision", "category_authority_revision")}}
        # A staged or uncommitted file at the same checkout is not the serving parent.
        (self.root / index_path("uk")).write_text("uncommitted replacement")
        after_items = {kept: before_items[kept], changed: {**before_items[changed], "content": "Updated body"},
                       fresh: before_items[fresh]}
        after = manifest_for("2026-12-16 00:00:00.123456", after_items)
        _, fresh_documents = documents_for(after, [fresh])
        after_indexes, after_documents, counts = retained_locale_documents(self.root, self.key, parent, after, fresh_documents)
        self.assertEqual(set(after_indexes), LOCALES)
        self.assertEqual(counts, {"locale_retained_article_count": 1, "locale_changed_article_count": 1,
                                  "locale_removed_article_count": 1})
        for language in LOCALES:
            index = after_documents[index_path(language)][1]
            self.assertEqual(index["generation"], after["generation"])
            self.assertEqual(index["base_content_hash"], after["content_hash"])
            self.assertEqual(set(index["items"]), {kept, fresh})
            self.assertEqual(index["items"][kept], locale_documents[index_path(language)][1]["items"][kept])
            self.assertEqual(set(after_documents[bodies_path(language, kept[:2])][1]["items"]), {kept, fresh})
        for other_origin in (checkout_origin + "-fork", checkout_origin + "?ref=main",
                             checkout_origin.replace("github.com", "example.invalid")):
            with self.subTest(origin=other_origin):
                git("remote", "set-url", "origin", other_origin)
                with self.assertRaisesRegex(Blocked, "source_repository_mismatch"):
                    retained_locale_documents(self.root, self.key, parent, after, fresh_documents)
        git("remote", "set-url", "origin", checkout_origin + ".git")
        with self.assertRaisesRegex(Blocked, "parent_manifest"):
            retained_locale_documents(self.root, self.key, {**parent, "cdn_content_hash": "0" * 64}, after, fresh_documents)
        self.proof.write_text(json.dumps({**{field: after[field] for field in verifier.PROOF_KEYS},
                                         "schema": GENERATION_PROOF_SCHEMA}))
        self.write_document("community/ko/index.json", {**after, "locale_indexes": after_indexes})
        for path, (language, document) in after_documents.items():
            target = self.root / path
            target.write_text(json.dumps(encrypt_document(document, self.key, path, language, "")))
        self.refresh_remote()
        self.assertEqual(self.run_verify()["locale_verified_objects"], 46)

    def test_index_success_cannot_hide_missing_unchanged_detail(self) -> None:
        import urllib.error
        missing = self.base + '/' + self.items['rconf-source-7']['path']
        del self.remote[missing]
        owner = self
        class MissingDetail(FakeOpener):
            def open(self, request, timeout):
                if request.full_url == missing:
                    raise urllib.error.URLError('synthetic unavailable detail')
                return super().open(request, timeout)
        with self.assertRaisesRegex(ValueError, 'complete immutable inventory'):
            self.run_verify(MissingDetail(owner.remote, owner.commit))

    def test_complete_catalog_verifies_every_object_with_four_joined_workers(self) -> None:
        import threading
        import time
        owner = self
        class ConcurrentDetails(FakeOpener):
            def __init__(self):
                super().__init__(owner.remote, owner.commit)
                self.active = self.maximum = 0
                self.paths = []
                self.lock = threading.Lock()
            def open(self, request, timeout):
                detail = '/workshop/curated/' in request.full_url
                with self.lock:
                    self.paths.append(request.full_url)
                    self.active += int(detail)
                    self.maximum = max(self.maximum, self.active)
                try:
                    if detail:
                        time.sleep(0.02)
                    return super().open(request, timeout)
                finally:
                    with self.lock:
                        self.active -= int(detail)
        opener = ConcurrentDetails()
        result = self.run_verify(opener)
        self.assertTrue(result['workshop_complete'])
        self.assertEqual(result['workshop_item_count'], len(self.items))
        self.assertEqual(result['workshop_verified_objects'], len(self.items) + 1)
        self.assertEqual(sum('/workshop/curated/' in path for path in opener.paths), len(self.items))
        self.assertEqual(opener.maximum, 4)
        self.assertEqual(opener.active, 0)
        self.assertEqual(verifier.VerificationBudget(8, 5).seconds, 825)

    def test_remote_detail_body_header_and_slow_fetch_fail_closed(self) -> None:
        import urllib.error
        path = self.base + '/' + self.items['rconf-source-0']['path']
        for mode in ('body', 'version', 'type', 'redirect', 'slow'):
            owner = self
            class Drift(FakeOpener):
                def open(self, request, timeout):
                    if request.full_url == path and mode == 'slow':
                        raise TimeoutError('synthetic original transport timeout')
                    response = super().open(request, timeout)
                    if request.full_url == path:
                        if mode == 'body': response.body = b'{}'
                        if mode == 'version': response.headers['x-jsd-version'] = 'c' * 40
                        if mode == 'type': response.headers['x-jsd-version-type'] = 'branch'
                        if mode == 'redirect': response.url = owner.base + '/other.json'
                    return response
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                self.run_verify(Drift(self.remote, self.commit))

    def test_descriptor_crypto_content_and_type_denials_before_network(self) -> None:
        import copy
        original = copy.deepcopy(self.items)
        for mode in ('uri', 'traversal', 'duplicate', 'uuid', 'type', 'base'):
            self.items = copy.deepcopy(original)
            item = self.items['rconf-source-0']
            if mode == 'uri': item['path'] = 'https://example.com/private.json'
            if mode == 'traversal': item['path'] = 'community/ko/workshop/curated/../../escape.json'
            if mode == 'duplicate': item['path'] = self.items['rconf-source-1']['path']
            if mode == 'uuid': item['uuid'] = 'other'
            if mode == 'type': item['capacity'] = True
            if mode == 'base': item['base_url'] = self.base.replace(self.commit, 'c' * 40)
            # Do not write unsafe paths; only the authenticated descriptor is changed.
            from export_community_cdn import WORKSHOP_MANIFEST_SCHEMA, workshop_export_proof
            self.write_document('community/ko/workshop/index.json', {
                'schema': WORKSHOP_MANIFEST_SCHEMA, 'language': 'ko', 'generated_at': '2026-10-07T00:00:00Z',
                'catalog_token': workshop_export_proof(self.items, self.posts)['catalog_token'], 'items': self.items,
            })
            opener = mock.Mock()
            with self.subTest(mode=mode), self.assertRaises(ValueError): self.run_verify(opener)
            opener.open.assert_not_called()
        self.items = original
        self.write_catalog()
        path = self.root / self.items['rconf-source-0']['path']
        doc = json.loads(path.read_text())
        doc['ciphertext'] = 'invalid'
        path.write_text(json.dumps(doc))
        with self.assertRaisesRegex(ValueError, 'decryption'): self.run_verify()

    def test_changed_board_posts_count_token_and_runtime_size_are_denied(self) -> None:
        from export_community_cdn import WORKSHOP_CONTENT_SCHEMA, WORKSHOP_MANIFEST_SCHEMA
        identity = 'rconf-source-0'
        item = self.items[identity]
        for mode in ('identity', 'post_board', 'token', 'size', 'detail_active_type', 'detail_capacity_type'):
            self.write_catalog()
            if mode == 'identity':
                self.write_document(item['path'], {'schema': WORKSHOP_CONTENT_SCHEMA, 'workshop': {**item, 'board_key': 'other'}, 'posts': self.posts[identity]}, identity)
            if mode.startswith('detail_'):
                bad = {**item, 'active': 1} if mode == 'detail_active_type' else {**item, 'capacity': False}
                self.write_document(item['path'], {'schema': WORKSHOP_CONTENT_SCHEMA, 'workshop': bad, 'posts': self.posts[identity]}, identity)
            if mode == 'post_board':
                self.write_document(item['path'], {'schema': WORKSHOP_CONTENT_SCHEMA, 'workshop': item, 'posts': [{**self.posts[identity][0], 'workshop_key': 'other'}]}, identity)
            if mode == 'token':
                self.write_document('community/ko/workshop/index.json', {'schema': WORKSHOP_MANIFEST_SCHEMA, 'language': 'ko', 'generated_at': 'now', 'catalog_token': '0' * 64, 'items': self.items})
            if mode == 'size': (self.root / item['path']).write_bytes(b'x' * (verifier.MAX_WORKSHOP_BYTES + 1))
            self.refresh_remote()
            opener = mock.Mock(wraps=FakeOpener(self.remote, self.commit))
            with self.subTest(mode=mode), self.assertRaises(ValueError): self.run_verify(opener)
            opener.open.assert_not_called()

    def test_shared_budget_and_cancellation_never_return_partial_success(self) -> None:
        from export_community_cdn import WORKSHOP_CONTENT_SCHEMA
        inventory, _ = verifier.workshop_inventory(self.root, self.key, self.base)
        for mode in ('cancel', 'expired'):
            budget = verifier.VerificationBudget(1, 0)
            if mode == 'cancel': budget.cancelled.set()
            else: budget.deadline = 0
            opener = mock.Mock()
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                verifier.verify_workshop_inventory(opener, self.base, self.commit, inventory, 1, 0, budget)
            opener.open.assert_not_called()
        # Successful slow chunks must not defer cancellation to end-of-body.
        import time
        path, body = inventory[0]
        response = FakeResponse(self.base + '/' + path, body, self.commit)
        calls = []
        def drip(limit):
            calls.append(limit)
            time.sleep(0.008)
            return response.read(1)
        response.read1 = drip
        opener = mock.Mock()
        opener.open.return_value = response
        budget = verifier.VerificationBudget(1, 0)
        budget.deadline = time.monotonic() + 0.03
        with self.assertRaises(ValueError):
            verifier.verify_workshop_inventory(opener, self.base, self.commit, [inventory[0]], 1, 0, budget)
        self.assertTrue(calls)
        self.assertLess(len(calls), len(body))
        joined_calls = len(calls)
        time.sleep(0.01)
        self.assertEqual(len(calls), joined_calls)

    def test_workflow_requires_full_preflight_before_native_reader_mutation(self) -> None:
        workflow = (Path(__file__).resolve().parents[1] / '.github/workflows/r-project-all.yml').read_text()
        gate = workflow.index('--workshop-root web-r_CDN2_community')
        self.assertLess(gate, workflow.index('- name: Preflight exact application reader transition'))
        self.assertLess(gate, workflow.index('- name: Publish and reopen exact application readers'))
        block = workflow[workflow.rfind('- name:', 0, gate):gate]
        self.assertIn('R_ECOSYSTEM_CONTENT_KEY: ${{ secrets.R_ECOSYSTEM_CONTENT_KEY }}', block)
        # The untouched historical bootstrap remains a stdlib-only caller.
        import builtins
        import importlib.util
        original_import = builtins.__import__
        def no_crypto(name, *args, **kwargs):
            if name.startswith('cryptography') or name == 'export_community_cdn':
                raise ImportError('legacy caller has no optional crypto dependencies')
            return original_import(name, *args, **kwargs)
        spec = importlib.util.spec_from_file_location('legacy_verifier_compatibility', Path(verifier.__file__))
        module = importlib.util.module_from_spec(spec)
        with mock.patch('builtins.__import__', side_effect=no_crypto):
            spec.loader.exec_module(module)
            with mock.patch.object(module.urllib.request, 'build_opener', return_value=FakeOpener(self.remote, self.commit)):
                result = module.verify(self.base, self.proof, self.assets, 1, 0)
        self.assertEqual(result['status'], 'verified')


if __name__ == "__main__":
    unittest.main()
