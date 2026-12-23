from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
import fcntl
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import secrets
from subprocess import CalledProcessError
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from owned_publication import (API_PATH, DOT_PATH, REQUEST_SCHEMA, Blocked, Conflict, Credentials, Jobs, RequestError,
                               canonical, digest, handler, signed_receipt, verify_receipt)
from owned_publication_workers import (Worker, build_community_digest, discover_community_digest,
                                       discover_community_digest_application,
                                       discover_notebook, scheduled_requests, stage_mirtype_test, verify_community, verify_community_digest,
                                       verify_l0, verify_notebook)
import publish_webr_editorial_notebook as notebook
from relay_dot_publication import observe, relay_request
import qualify_webr_community_locales as locale_preflight
import qualify_webr_workshop_covers as cover_preflight


SLUG = "2026-12-14-us-cpi-grocery-gap"
PARENT = "b" * 64


def request(**changes):
    return {
        "schema": REQUEST_SCHEMA, "app": "webr", "job_type": "notebook.preview",
        "target_environment": "testgo", "run_key": "2026-12-14T09:30:00+09:00",
        "repository": "statground/web-r_contents", "commit_sha": "a" * 40,
        "content_ids": [SLUG], "idempotency_key": "daily-notebook-1214", **changes,
    }


def notebook_fixture(body, _approval, _out):
    cells = [{"mode": "markdown", "id": 1, "source": "Read the table."},
             {"mode": "r", "id": 2, "source": "print(1 + 1)"}]
    outputs = [{"id": 2, "output": {"type": "text", "text": "2"}}]
    document = {"schema": "webr.editorial-preview.v1", "id": body["content_ids"][0], "title": "Same title",
                "data_markdown": [{"id": 1, "source": cells[0]["source"]}],
                "data_rcode": [{"id": 2, "source": cells[1]["source"]}], "data_rcode_result": outputs,
                "data_rpackage": [], "data_meta": {"version": "split-v1"}}
    compiled = {k: document[k] for k in ("id", "title")}
    compiled.update(description="Same description", cells=cells, required_packages=[])
    files = {"notebook-document.json": canonical(document), "input.json": canonical(compiled),
             "result.json": canonical({"r_results": outputs}), "index.html": b"<p>Notebook</p>"}
    return files, {"fixture": True}


@contextmanager
def service(store, creds, dot_states=None):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(store, creds, dot_states))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


class OwnedPublicationTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.jobs = Jobs(self.root)
        self.tokens = {
            app: {role: secrets.token_hex(32) for role in ("submit", "read", "receipt_key")}
            for app in ("webr", "mirtype")
        }
        self.credentials = Credentials(self.tokens)
        fields = ("app", "job_type", "repository", "run_key", "commit_sha", "content_ids")
        approved = {name: request()[name] for name in fields}
        self.approval = {**approved, "repository_path": "/reviewed", "shadow_handoff_approved": True,
                         "shadow_parent_generation": PARENT}

    def effect_count(self):
        with closing(self.jobs.connect()) as db:
            return db.execute("SELECT count(*) FROM shadow_handoffs").fetchone()[0]

    def test_workshop_cover_preflight_requires_signed_test_and_review_evidence(self):
        slug = "rconf-user-2004"
        image = b"RIFF0000WEBPreviewed image"
        checksum = digest(image)
        descriptor = {"workshop_uuid": slug, "sha256": checksum}
        metadata = {**descriptor, "workshop_slug": slug, "mime_type": "image/webp", "alt_ko": "행사 발표자"}
        cover = {"slug": slug, "uuid": slug, "sha256": checksum, "mime_type": "image/webp", "alt_ko": metadata["alt_ko"],
                 "source_path": f"r-community/workshop-artwork/{slug}/cover.webp", "base_cover": "/old.webp"}
        repository = self.root / "git"
        repository.mkdir(mode=0o700)
        key = bytes.fromhex(self.tokens["webr"]["receipt_key"])
        key_path = self.root / "receipt.key"
        key_path.write_bytes(key)
        key_path.chmod(0o600)
        live = {"origin": "https://testgo.web-r.org", "checks": ["covers", "sitemap"], "ids": [slug],
                "generation": PARENT, "article_locale_sha256": {}}
        older = request(job_type="community.review", content_ids=[slug], run_key="2026-12-14T18:30:00+09:00")
        newer = {**older, "commit_sha": "c" * 40, "idempotency_key": "workshop-cover-test-selection"}
        selection_path = "r-community/queue/cover-only.json"
        selection = {"community_uuids": [], "existing_workshop_cover_ids": [slug],
                     "excluded_unverified_community_uuids": [], "review_commit": older["commit_sha"],
                     "scope": "TEST only; validated content selection for the owner publisher, not a native deployment trigger or acknowledgment"}

        def build(body, _approval, _output):
            files = {"r-community-review.json": canonical({"drafts": []}),
                     "community-cover-digests.json": canonical({slug: descriptor})}
            if body["commit_sha"] == newer["commit_sha"]:
                files["community-test-selection.json"] = canonical(selection)
            return files, {"controller_commit": "d" * 40}

        approvals = [{**older, "repository_path": str(repository)},
                     {**newer, "repository_path": str(repository), "selection_path": selection_path}]
        with (patch.dict("owned_publication_workers.BUILD", {"community.review": build}),
              patch("owned_publication_workers.exact_repo")):
            worker = Worker(self.jobs, {"webr": key}, approvals, {"community.review": lambda *_: live})
            worker.proof_scope = "live-test"
            review_job, _ = self.jobs.submit(older)
            review = worker.run(review_job["job_id"])
            proof = {"job_id": review_job["job_id"], "commit_sha": older["commit_sha"],
                     "artifact_sha256": review["receipt"]["evidence"]["artifact_sha256"]}
            selection.update(owner_review=proof, review_artifact_id="owner:" + review_job["job_id"])
            test_job, _ = self.jobs.submit(newer)
            tested = worker.run(test_job["job_id"])

        candidate = {"schema": cover_preflight.CANDIDATE_SCHEMA, "articles": [], "covers": [cover],
                     "editorial_source_revision": newer["commit_sha"], "selection_sha256": digest(canonical(selection)),
                     "owner_review": proof, "review_commit": proof["commit_sha"],
                     "review_artifact_id": selection["review_artifact_id"], "test_community_authority": PARENT,
                     "expected_community_authority": PARENT, "test_article_locale_sha256": {}}
        candidate_file = self.root / "cover-candidate.json"
        candidate_file.write_bytes(canonical(candidate))
        candidate_file.chmod(0o600)
        settings = {"state": str(self.root), "candidate": str(candidate_file), "selection": selection_path,
                    "test_job_id": test_job["job_id"]}

        def source(_repo, _revision, path):
            if path == selection_path:
                return canonical(selection)
            return canonical(metadata) if path.endswith("cover.json") else image

        with (patch.object(cover_preflight, "exact_repo"), patch.object(cover_preflight, "git"),
              patch.object(cover_preflight, "source_file", side_effect=source),
              patch.object(cover_preflight, "verify_community", return_value=live) as fresh,
              patch.object(cover_preflight, "public_cover_parents") as parents):
            images, report = cover_preflight.qualify(settings)
            self.assertEqual(images[slug]["bytes"], image)
            self.assertTrue(images[slug]["path"].endswith(checksum + ".webp"))
            self.assertEqual(report["workshop_cover_test_job_id"], test_job["job_id"])
            candidate_file.write_bytes(canonical({**candidate, "covers": [{**cover, "alt_ko": "변경된 설명"}]}))
            with self.assertRaisesRegex(Blocked, "workshop_cover_review_metadata"):
                cover_preflight.qualify(settings)
            candidate_file.write_bytes(canonical(candidate))
            fresh.return_value = {**live, "generation": "e" * 64}
            with self.assertRaisesRegex(Blocked, "workshop_cover_test_parent_changed"):
                cover_preflight.qualify(settings)
            self.assertEqual(parents.call_count, 1)
            self.assertEqual(self.jobs.get(test_job["job_id"]), tested)
            self.assertEqual(self.effect_count(), 0)

    def test_locale_production_input_reuses_exact_owner_jobs_without_effects(self):
        uid = "b494a6e0-2428-241f-060a-d1bb814646d3"
        repository = self.root / "git"
        repository.mkdir(mode=0o700)
        key = bytes.fromhex(self.tokens["webr"]["receipt_key"])
        key_path = self.root / "receipt.key"
        key_path.write_bytes(key)
        key_path.chmod(0o600)
        variants = {lang: {"title": f"Title {lang}", "summary": "Metadata", "body_markdown": "Article"}
                    for lang in locale_preflight.LOCALES}
        original = b"<p>Original evidence</p>"
        capture = "581832a0-5bc7-475d-8ad3-b65e59803cab"
        url = "https://example.org/article"
        l0 = {"payload_sha256": digest(original), "capture_id": capture, "source_item_id": url,
              "observed_at": "2026-12-14T00:00:00+00:00", "capture_class": "official-html", "coverage": "full_original"}
        object_path = f"l0/{l0['payload_sha256']}.html"
        for path, body in ((object_path, original), (f"inbound/{capture}.json", canonical({
                **l0, "object_path": object_path, "status": 200, "url": url, "payload_bytes": len(original)}))):
            target = self.root / path
            target.parent.mkdir(mode=0o700, exist_ok=True)
            target.write_bytes(body)
            target.chmod(0o600)
        draft = {"uuid": uid, "locales": {"variants": variants}, "publication_gate": "owner_readback_required",
                 "sources": [{"url": url, "l0": l0}]}
        hashes = {uid: {lang: digest(canonical(text)) for lang, text in variants.items()}}
        live = {"origin": "https://testgo.web-r.org", "checks": sorted(locale_preflight.CHECKS),
                "ids": [uid], "generation": PARENT, "article_locale_sha256": hashes}
        run_key = "2026-12-14T18:30:00+09:00"
        older = request(job_type="community.review", content_ids=[uid], run_key=run_key)
        newer = {**older, "commit_sha": "c" * 40, "idempotency_key": "community-test-selection"}
        review_file = canonical({"drafts": [draft]})
        selection = {"community_uuids": [uid], "existing_workshop_cover_ids": [],
                     "excluded_unverified_community_uuids": [], "review_commit": older["commit_sha"],
                     "scope": "TEST only; validated content selection for the owner publisher, not a native deployment trigger or acknowledgment"}

        def build(body, _approval, _output):
            files = {"r-community-review.json": review_file}
            if body["commit_sha"] == newer["commit_sha"]:
                files.update({"community-test-selection.json": canonical(selection), "community-cover-digests.json": b"{}"})
            return files, {"controller_commit": "d" * 40}

        approvals = [{**older, "repository_path": str(repository)},
                     {**newer, "repository_path": str(repository), "selection_path": "selected.json"}]
        with (patch.dict("owned_publication_workers.BUILD", {"community.review": build}),
              patch("owned_publication_workers.exact_repo")):
            worker = Worker(self.jobs, {"webr": key}, approvals, {"community.review": lambda *_: live})
            worker.proof_scope = "live-test"
            old_job, _ = self.jobs.submit(older)
            review = worker.run(old_job["job_id"])
            selection["review_artifact_id"] = "owner:" + old_job["job_id"]
            proof = {"job_id": old_job["job_id"], "commit_sha": older["commit_sha"],
                     "artifact_sha256": review["receipt"]["evidence"]["artifact_sha256"]}
            selection["owner_review"] = proof
            new_job, _ = self.jobs.submit(newer)
            tested = worker.run(new_job["job_id"])

        candidate = {"schema": locale_preflight.CANDIDATE_SCHEMA, "articles": [{**draft, "events": []}], "covers": [],
                     "editorial_source_revision": newer["commit_sha"], "selection_sha256": digest(canonical(selection)),
                     "owner_review": proof, "review_commit": older["commit_sha"],
                     "review_artifact_id": selection["review_artifact_id"], "test_community_authority": PARENT,
                     "expected_community_authority": PARENT, "test_article_locale_sha256": hashes}
        selection_path = "r-community/queue/selection.json"

        def qualify(data):
            return locale_preflight.qualify(self.root, canonical(data), new_job["job_id"], selection_path, self.root)

        with (patch.object(locale_preflight, "exact_repo"), patch.object(locale_preflight, "git"),
              patch.object(locale_preflight, "source_file", side_effect=lambda _repo, _ref, path:
                           canonical(selection) if path == selection_path else b'{"events":[]}'),
              patch.object(locale_preflight, "verify_community", return_value=live) as fresh,
              patch.object(locale_preflight, "verify_public_parents") as parents):
            verified = qualify(candidate)
            self.assertEqual(verified, qualify(candidate))
            self.assertEqual(verified["article_locale_sha256"], hashes)
            self.assertEqual(self.jobs.get(new_job["job_id"]), tested)
            self.assertEqual(self.effect_count(), 0)
            self.assertEqual(parents.call_count, 2)
            modified = json.loads(canonical(candidate))
            modified["articles"][0]["locales"]["variants"].pop("uk")
            with self.assertRaisesRegex(Blocked, "community_locale_candidate_content"):
                qualify(modified)
            with self.assertRaisesRegex(Blocked, "community_locale_test_readback"):
                qualify({**candidate, "test_article_locale_sha256": {}})
            fresh.return_value = {**live, "generation": "e" * 64}
            with self.assertRaisesRegex(Blocked, "community_locale_test_changed"):
                qualify(candidate)
            self.assertEqual(parents.call_count, 2)
            (self.root / object_path).write_bytes(b"changed")
            with self.assertRaisesRegex(Blocked, "community_l0_bytes"):
                qualify(candidate)

    def test_locale_production_parent_must_match_both_public_hosts(self):
        row = {"uuid": "b494a6e0-2428-241f-060a-d1bb814646d3", "base_sha256": "a" * 64,
               "source_id": "source:example", "original_created_at": "2026-12-14T00:00:00+09:00"}
        expected = [PARENT, row["base_sha256"], row["source_id"], row["original_created_at"]]
        with (patch.object(locale_preflight, "source_file", return_value=b""),
              patch.object(locale_preflight, "command", side_effect=[canonical(expected), canonical(["c" * 64, *expected[1:]])]) as read):
            with self.assertRaisesRegex(Blocked, "community_locale_public_parent_changed"):
                locale_preflight.verify_public_parents(self.root, "c" * 40, [row], PARENT)
            self.assertEqual([args.args[0][-2] for args in read.call_args_list], list(locale_preflight.PUBLIC_ORIGINS))

    def test_community_handoff_requires_source_bound_locale_proof(self):
        uid = "b494a6e0-2428-241f-060a-d1bb814646d3"
        selection = {"community_uuids": [uid], "existing_workshop_cover_ids": []}
        approved = {"repository_path": str(self.root), "tools_commit": "a" * 40}
        selected = request(job_type="community.review", content_ids=[uid])
        variant = {"title": "Sommaire", "summary": "Description", "body_markdown": "Édition."}
        artifact = Mock()
        artifact.files.return_value = {"r-community-review.json": canonical({"drafts": [
            {"uuid": uid, "locales": {"variants": {"fr": variant}}},
        ]})}
        result = {"verified_community_uuids": [uid], "verified_cover_ids": [], "community_authority": PARENT}
        with (patch("owned_publication_workers.community_input", return_value=selection),
              patch("owned_publication_workers.community_review_inputs", return_value=self.root),
              patch("owned_publication_workers.command", return_value=canonical(result)) as command):
            with self.assertRaisesRegex(Blocked, "community_testgo_locale_proof"):
                verify_community(selected, approved, artifact)
            result["verified_article_locales"] = {uid: {"fr": "0" * 64}}
            command.return_value = canonical(result)
            with self.assertRaisesRegex(Blocked, "community_testgo_locale_proof"):
                verify_community(selected, approved, artifact)
            result["verified_article_locales"] = {uid: {"fr": digest(canonical(variant))}}
            command.return_value = canonical(result)
            self.assertEqual(verify_community(selected, approved, artifact)["article_locale_sha256"],
                             result["verified_article_locales"])

    def test_community_selection_cannot_replace_a_review_only_receipt(self):
        body = request(job_type="community.review", run_key="2026-12-15T18:30:00+09:00",
                       content_ids=["b494a6e0-2428-241f-060a-d1bb814646d3"])
        key = b"c" * 32
        job, _ = self.jobs.submit(body)
        running = self.jobs.advance(job, "running")
        receipt = signed_receipt(key, running, "validated", {"review_only": True})
        reviewed = self.jobs.advance(running, "validated", receipt)
        selection_approval = {**reviewed["request"], "repository_path": str(self.root),
                              "selection_path": "r-community/queue/selection.json"}
        with (patch("owned_publication_workers.exact_repo"),
              patch("owned_publication_workers.materialize_artifact") as materialize):
            result = Worker(self.jobs, {"webr": key}, [selection_approval]).run(reviewed["job_id"])
        materialize.assert_not_called()
        self.assertEqual(result, {**reviewed, "reason": "community_selection_requires_new_commit"})
        self.assertEqual(self.jobs.get(reviewed["job_id"]), reviewed)

    def test_mirtype_stage_waits_for_native_lock_and_resumes_same_signed_request(self):
        body = request(app="mirtype", job_type="editorial.prepare", target_environment="test",
                       repository="statground/mirtype_contents", run_key="2026-12-14T09:00:00+09:00",
                       content_ids=["existing-mirtype-source"])
        descriptor = {"source": body["commit_sha"], "schema": "mirtype.test-publication.v1"}
        checks = [({"id": body["content_ids"][0]}, {"supplement": True})]
        payload = {"request": descriptor, "checks": checks, "notice": None}
        approval = {**body, "repository_path": str(self.root), "tools_commit": "b" * 40,
                    "native_test_stage_approved": True, "native_test_parent_generation": PARENT,
                    "base_commit": "c" * 40, "transform": "d" * 40}
        config = self.root / "mirtype-job.json"
        config.write_bytes(canonical({"source_repository": str(self.root), "transform": approval["transform"]}))
        state = self.root / ".local/state/mirtype-test-publication"
        state.mkdir(parents=True)
        lock = state / "lock"
        lock.touch()
        module = Mock(HOST="https://test.mirtype.com", CONFIG=config, STATE=state, ReadbackMismatch=RuntimeError,
                      SITEMAP_ORIGINS=(), WRITER="/usr/local/sbin/mirtype-publish-test")
        generation = "e" * 64
        module.release_id.return_value = generation
        native_receipt = {"source": body["commit_sha"], "generation": generation,
                          "verified_ids": body["content_ids"], "verified_notice": None}
        native_write = Mock()
        pending = state / "pending.json"

        def reconcile(*, before_publish, readback, select_request):
            select_request(descriptor)
            receipt = state / "verified.json"
            if not pending.exists():
                before_publish(body["commit_sha"], PARENT, checks, None)
                pending.write_bytes(canonical({"source": body["commit_sha"], "base": approval["base_commit"],
                                               "transform": approval["transform"]}))
                native_write()
                raise CalledProcessError(1, ["test-writer"])
            readback(checks, None, generation)
            receipt.write_bytes(canonical(native_receipt))
            pending.unlink()

        module.reconcile.side_effect = reconcile
        build = Mock(return_value=({"mirtype-test-selection.json": canonical(payload)},
                                   {"controller_commit": approval["tools_commit"]}))
        verify = Mock(return_value={"generation": generation})
        job, _ = self.jobs.submit(body)
        worker = Worker(self.jobs, self.credentials.keys, [approval], {"editorial.prepare": verify})
        with (patch("owned_publication_workers.Path.home", return_value=self.root),
              patch("owned_publication_workers.MIRTYPE_TEST_CONFIG", config),
              patch("owned_publication_workers.exact_repo"),
              patch("owned_publication_workers.mirtype_selection", return_value=(module, checks, None, descriptor)),
              patch.dict("owned_publication_workers.BUILD", {"editorial.prepare": build})):
            with lock.open("rb") as locked:
                fcntl.flock(locked, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.assertEqual(worker.run(job["job_id"])["state"], "validated")
                module.reconcile.assert_not_called()
                verify.assert_not_called()
            pending.write_bytes(canonical({"source": "f" * 40, "restore_required": True}))
            rejected = worker.run(job["job_id"])
            self.assertEqual(rejected["reason"], "mirtype_native_pending_requires_reconciliation")
            module.reconcile.assert_not_called()
            pending.unlink()
            self.assertEqual(worker.run(job["job_id"], retry=True)["state"], "validated")
            verify.assert_not_called()
            verified = worker.run(job["job_id"])
            replayed, created = self.jobs.submit(body)
            self.assertFalse(created)
            self.assertEqual(verified, worker.run(replayed["job_id"]))
        evidence = verify_receipt(self.credentials.keys["mirtype"], verified["receipt"])["evidence"]
        self.assertEqual(verified["state"], "test_verified")
        self.assertEqual(evidence["native_test_stage"]["receipt_sha256"], digest(canonical(native_receipt)))
        self.assertEqual(evidence["test_readback"]["generation"], generation)
        self.assertEqual(module.reconcile.call_count, 2)
        native_write.assert_called_once()
        verify.assert_called_once()
        build.assert_called_once()

    def test_digest_rehearsal_uses_existing_slot_and_rejects_competing_revision(self):
        body = request(job_type="community.digest", repository="statground/Statground_Data_R-project",
                       run_key="2026-12-14T16:51:00+09:00", content_ids=["r-community-daily-digest"],
                       idempotency_key="community-digest:2026-12-14")
        slot = datetime.fromisoformat(body["run_key"])
        approval_file = self.root / "digest-requests.json"
        approval_file.write_bytes(canonical([body]))
        approval_file.chmod(0o600)
        self.assertEqual([], list(scheduled_requests(approval_file, slot - timedelta(seconds=1))))
        due, = scheduled_requests(approval_file, slot)
        first, created = self.jobs.submit(due)
        self.assertTrue(created)
        repeated, created = self.jobs.submit(due)
        self.assertFalse(created)
        self.assertEqual(first["job_id"], repeated["job_id"])
        with self.assertRaises(Conflict):
            self.jobs.submit({**due, "commit_sha": "b" * 40})
        with self.assertRaises(RequestError):
            self.jobs.submit({**due, "target_environment": "prod"})
        with self.assertRaises(RequestError):
            self.jobs.submit({**due, "idempotency_key": "duplicate-digest-slot"})
        self.assertEqual(0, self.effect_count())

    def test_digest_rehearsal_rejects_nonlocal_configuration_and_unplanned_events(self):
        body = {"commit_sha": "a" * 40, "run_key": "2026-12-14T16:51:00+09:00"}
        runtime = {"collector_commit": body["commit_sha"], "clickhouse_url": "http://192.0.2.4:8123"}
        with self.assertRaisesRegex(Blocked, "community_digest_test_endpoint"):
            build_community_digest(body, {"digest_runtime": runtime}, self.root)
        artifact = Mock()
        artifact.files.return_value = {
            "community-digest-plan.json": canonical({"record_count": 0, "digest_ids": [], "records": []}),
            "community-digest-events.json": canonical([{"event_id": "unplanned"}]),
        }
        with self.assertRaisesRegex(Blocked, "community_digest_plan_mismatch"):
            verify_community_digest(body, {}, artifact)

    def test_owner_discovers_digest_at_1651_without_new_daily_input(self):
        approval = {"app": "webr", "job_type": "community.digest", "run_key": "daily",
                    "repository": "statground/Statground_Data_R-project", "commit_sha": "a" * 40,
                    "repository_path": "/reviewed", "content_ids": ["r-community-daily-digest"]}
        slot = datetime.fromisoformat("2026-12-14T16:51:00+09:00")
        with patch("owned_publication_workers.exact_repo") as validate:
            self.assertIsNone(discover_community_digest([approval], slot - timedelta(seconds=1)))
            validate.assert_not_called()
            eligible = discover_community_digest([approval], slot)
            repeated = discover_community_digest([approval], slot + timedelta(minutes=1))
            next_day = discover_community_digest([approval], slot + timedelta(days=1))
            self.assertEqual(eligible, repeated)
            self.assertEqual(eligible["idempotency_key"], "community-digest:2026-12-14")
            self.assertEqual(next_day["run_key"], "2026-12-15T16:51:00+09:00")
            self.assertEqual(next_day["idempotency_key"], "community-digest:2026-12-15")
            validate.assert_called_with("/reviewed", approval["repository"], approval["commit_sha"])
            with self.assertRaisesRegex(Blocked, "community_digest_selection_ambiguous"):
                discover_community_digest([approval, {**approval, "commit_sha": "b" * 40}], slot)

    def test_digest_apply_requires_isolated_writer_and_signed_parent(self):
        worker = Worker(self.jobs, self.credentials.keys, [])
        runtime = {"apply_test_approved": True, "collector_sha256": "b" * 64}
        request_data = request(job_type="community.digest.apply",
                               repository="statground/Statground_Data_R-project",
                               run_key="2026-12-14T16:51:00+09:00", content_ids=["r-community-daily-digest"],
                               idempotency_key="community-digest-apply:2026-12-14",
                               expected_parent_generation="c" * 64, artifact_sha256="b" * 64,
                               manifest_sha256="c" * 64)
        job, _ = self.jobs.submit(request_data)
        artifact = Mock(manifest={"runtime": {"collector_sha256": runtime["collector_sha256"]}})
        proof = {"test_readback": {"apply_parent": "d" * 64}}
        with patch("owned_publication_workers.socket.if_nameindex", return_value=[(1, "lo"), (2, "eth0")]):
            with self.assertRaisesRegex(Blocked, "community_digest_isolated_write_not_approved"):
                worker.apply_community_digest(job, self.credentials.keys["webr"], {"digest_runtime": runtime})
        with (patch("owned_publication_workers.socket.if_nameindex", return_value=[(1, "lo")]),
              patch.object(worker, "artifact_for", return_value=(artifact, proof)),
              patch("owned_publication_workers.read_digest_rows") as readback):
            with self.assertRaisesRegex(Blocked, "expected_parent_generation_conflict"):
                worker.apply_community_digest(job, self.credentials.keys["webr"], {"digest_runtime": runtime})
            readback.assert_not_called()

    def test_digest_discovery_derives_one_apply_request_from_verified_receipt(self):
        body = request(job_type="community.digest", repository="statground/Statground_Data_R-project",
                       run_key="2026-12-14T16:51:00+09:00", content_ids=["r-community-daily-digest"],
                       idempotency_key="community-digest:2026-12-14")
        job, _ = self.jobs.submit(body)
        approval = {**body, "run_key": "daily", "repository_path": "/reviewed",
                    "digest_runtime": {"apply_test_approved": True}}
        proof = {"artifact_sha256": "b" * 64, "manifest_sha256": "c" * 64,
                 "test_readback": {"scope": "isolated-test", "digest_ids": ["sha256:" + "d" * 64],
                                   "apply_parent": "e" * 64}}
        keys = self.credentials.keys
        self.assertIsNone(discover_community_digest_application([approval], job, keys))
        job.update(state="test_verified", receipt=signed_receipt(keys["webr"], job, "test_verified", proof))
        with (patch("owned_publication_workers.socket.if_nameindex", return_value=[(1, "lo")]),
              patch("owned_publication_workers.exact_repo")):
            first = discover_community_digest_application([approval], job, keys)
            second = discover_community_digest_application([approval], job, keys)
        self.assertEqual(first, second)
        self.assertEqual(first["expected_parent_generation"], proof["test_readback"]["apply_parent"])
        self.assertEqual(first["commit_sha"], body["commit_sha"])
        queued, first_created = self.jobs.submit(first)
        repeated, second_created = self.jobs.submit(second)
        self.assertTrue(first_created)
        self.assertFalse(second_created)
        self.assertEqual(queued["job_id"], repeated["job_id"])

    def test_owner_discovery_queues_same_approved_notebook_once(self):
        approved = {**self.approval, "pull_request": 5}
        repository = {"full_name": approved["repository"]}
        due = datetime.fromisoformat(approved["run_key"])
        pull = {"number": 5, "state": "open", "draft": False,
                "base": {"ref": "main", "repo": repository},
                "head": {"ref": "dot/notebook-" + SLUG, "repo": repository, "sha": approved["commit_sha"]}}
        fetch_pull, fetch_source = Mock(return_value=pull), Mock()

        self.assertIsNone(discover_notebook([approved], fetch_pull, due - timedelta(seconds=1)))
        self.assertIsNone(discover_notebook([approved], fetch_pull, due + timedelta(days=1)))
        fetch_pull.assert_not_called()
        first = discover_notebook([approved], fetch_pull, due, fetch_source=fetch_source)
        old_job, was_created = self.jobs.submit(request())
        self.assertTrue(was_created)
        job, was_created = self.jobs.submit(first)
        self.assertFalse(was_created)
        self.assertEqual(old_job["job_id"], job["job_id"])
        fetch_pull.assert_called_once_with(5)
        fetch_source.assert_called_once_with(Path("/reviewed"), approved["repository"], 5, approved["commit_sha"])
        self.assertEqual(0, self.effect_count())

    def test_owner_discovery_checks_pr_head_before_fetching_source(self):
        approved = {**self.approval, "pull_request": 5}
        repository = {"full_name": approved["repository"]}
        due = datetime.fromisoformat(approved["run_key"])
        body = {"number": 5, "state": "open", "draft": False,
                "base": {"ref": "main", "repo": repository},
                "head": {"ref": "dot/notebook-" + SLUG, "repo": repository, "sha": approved["commit_sha"]}}
        fetch_source = Mock()
        for invalid in ({**body, "draft": True}, {**body, "state": "closed"},
                        {**body, "head": {**body["head"], "sha": "c" * 40}},
                        {**body, "head": {**body["head"], "repo": {"full_name": "other/web-r_contents"}}}):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(Blocked, "notebook_pull_request_head_changed"):
                    discover_notebook([approved], Mock(return_value=invalid), due, fetch_source=fetch_source)
        fetch_source.assert_not_called()
        with self.assertRaisesRegex(Blocked, "notebook_due_selection_ambiguous"):
            discover_notebook([approved, approved], Mock(), due)

    def call(self, origin, url, app, role, body=None):
        opener = Request(origin + url, data=canonical(body) if body is not None else None,
                         headers={"Authorization": "Bearer " + self.tokens[app][role],
                                  "Content-Type": "application/json"})
        try:
            with urlopen(opener, timeout=8) as result:
                return result.status, json.load(result)
        except HTTPError as error:
            with error:
                return error.code, json.load(error)

    def test_http_duplicate_conflict_and_app_scopes(self):
        with service(self.jobs, self.credentials) as origin, ThreadPoolExecutor(max_workers=8) as workers:
            results = list(workers.map(lambda _: self.call(origin, API_PATH, "webr", "submit", request()), range(8)))
            self.assertEqual([201] + [200] * 7, sorted([code for code, _ in results], reverse=True))
            ids = {item["job_id"] for _, item in results}
            self.assertEqual(1, len(ids))
            job_id = ids.pop()
            pair = API_PATH + "/" + job_id
            self.assertEqual(200, self.call(origin, pair, "webr", "read")[0])
            self.assertEqual(404, self.call(origin, pair + "/receipt", "mirtype", "read")[0])
            self.assertEqual(401, self.call(origin, pair, "webr", "submit")[0])
            self.assertEqual(403, self.call(origin, API_PATH, "mirtype", "submit", request())[0])
            self.assertEqual(409, self.call(origin, API_PATH, "webr", "submit", request(commit_sha="c" * 40))[0])
            self.assertEqual(400, self.call(origin, API_PATH, "webr", "submit", request(target_environment="prod"))[0])
            self.assertEqual(400, self.call(origin, API_PATH, "webr", "submit", {**request(), "command": "false"})[0])
            self.assertEqual(400, self.call(origin, API_PATH, "webr", "submit", request(run_key="2026-12-14T09:31:00+09:00"))[0])
            alias = request(idempotency_key="same-request-other-producer")
            self.assertEqual(job_id, self.call(origin, API_PATH, "webr", "submit", alias)[1]["job_id"])

    def test_dot_submission_reuses_scheduled_job_without_publication_authority(self):
        dot = {app: {role: secrets.token_hex(32) for role in ("read", "submit")}
               for app in ("webr", "mirtype")}
        credentials = Credentials(self.tokens, dot)
        for app, roles in dot.items():
            self.tokens[app].update({"dot_" + name: token for name, token in roles.items()})
        webr, mirtype = f"{DOT_PATH}/webr/jobs", f"{DOT_PATH}/mirtype/jobs"
        with service(self.jobs, credentials) as origin, ThreadPoolExecutor(max_workers=8) as pool:
            responses = list(pool.map(lambda _: self.call(origin, webr, "webr", "dot_submit", request()), range(8)))
            self.assertEqual([202] + [200] * 7, sorted((code for code, _ in responses), reverse=True))
            ids = {body["job_id"] for _, body in responses}
            self.assertEqual(1, len(ids))
            job_id = ids.pop()
            code, from_timer = self.call(origin, API_PATH, "webr", "submit", request())
            self.assertEqual((200, job_id), (code, from_timer["job_id"]))
            self.assertEqual([job_id], self.jobs.pending())
            self.assertEqual(409, self.call(origin, webr, "webr", "dot_submit", request(commit_sha="b" * 40))[0])
            self.assertEqual(400, self.call(origin, webr, "webr", "dot_submit", request(target_environment="prod"))[0])
            apply = request(job_type="notebook.publish", artifact_sha256=PARENT, manifest_sha256=PARENT,
                            expected_parent_generation=PARENT)
            self.assertEqual(403, self.call(origin, webr, "webr", "dot_submit", apply)[0])
            self.assertEqual(403, self.call(origin, mirtype, "webr", "dot_submit", request())[0])
            self.assertEqual(401, self.call(origin, API_PATH, "webr", "dot_submit", request())[0])
            self.assertEqual(401, self.call(origin, webr, "webr", "submit", request())[0])
            self.assertEqual(401, self.call(origin, webr, "webr", "dot_read", request())[0])
            self.assertEqual(404, self.call(origin, f"{DOT_PATH}/statground/jobs", "webr", "dot_submit", request())[0])

            first = Worker(self.jobs, credentials.keys, [], {}).run(job_id)
            self.assertEqual("blocked", first["state"])
            status = webr + "/" + job_id
            code, body = self.call(origin, status, "webr", "dot_read")
            self.assertEqual((200, "blocked", False), (code, body["state"], body["receipt_available"]))
            self.assertNotIn("receipt", body)
            self.assertEqual(404, self.call(origin, status + "/receipt", "webr", "dot_read")[0])
            self.assertEqual(404, self.call(origin, status, "mirtype", "dot_read")[0])
            self.assertEqual(401, self.call(origin, status, "webr", "dot_submit")[0])
            self.assertEqual(0, self.effect_count())

            article = request(app="mirtype", job_type="editorial.prepare", target_environment="test",
                              repository="statground/mirtype_contents", run_key="2026-12-14T09:00:00+09:00")
            code, body = self.call(origin, mirtype, "mirtype", "dot_submit", article)
            self.assertEqual(202, code)
            self.assertEqual(200, self.call(origin, mirtype + "/" + body["job_id"], "mirtype", "dot_read")[0])

    def test_dot_only_service_uses_distinct_state_and_hides_owner_api(self):
        dot = {app: {role: secrets.token_hex(32) for role in ("read", "submit")}
               for app in ("webr", "mirtype")}
        credentials = Credentials({}, dot, dot_only=True)
        for app, roles in dot.items():
            self.tokens[app].update({"dot_" + name: token for name, token in roles.items()})
        mirtype_state = Jobs(self.root / "mirtype")
        with service(None, credentials, {"webr": self.jobs, "mirtype": mirtype_state}) as origin:
            article = request(app="mirtype", job_type="editorial.prepare", target_environment="test",
                              repository="statground/mirtype_contents", run_key="2026-12-14T09:00:00+09:00")
            code, body = self.call(origin, f"{DOT_PATH}/mirtype/jobs", "mirtype", "dot_submit", article)
            self.assertEqual(202, code)
            self.assertIsNotNone(mirtype_state.get(body["job_id"]))
            self.assertIsNone(self.jobs.get(body["job_id"]))
            self.assertEqual(404, self.call(origin, API_PATH, "webr", "submit", request())[0])

    def test_operations_ingress_relays_to_test_without_replacing_terminal_proof(self):
        owner_queue = Jobs(self.root / "owner-ingress")
        job, created = owner_queue.submit(request())
        self.assertTrue(created)
        job_id = job["job_id"]
        (exported, original), = owner_queue.dot_relay_batch("webr", 12)
        self.assertEqual(job_id, exported)

        def test_submit(body):
            state, _ = self.jobs.submit(body)
            return {"job_id": state["job_id"], "state": state["state"], "checkpoint": state["checkpoint"],
                    "receipt_available": bool(state["receipt"])}

        summary = relay_request(exported, original, test_submit)
        self.assertEqual("queued", summary["state"])
        self.assertEqual(summary, relay_request(exported, original, test_submit))
        self.assertEqual([job_id], self.jobs.pending())
        with self.assertRaisesRegex(ValueError, "request identity"):
            relay_request(exported, {**original, "commit_sha": "c" * 40}, test_submit)
        observe({"webr": owner_queue}, [["webr", job_id, {**summary, "state": "validated", "checkpoint": "validated"}]])
        delayed = {**summary, "reason": "test_intake_unavailable"}
        observe({"webr": owner_queue}, [["webr", job_id, delayed]])
        self.assertEqual("validated", owner_queue.dot_test_status(job_id)["state"])
        observe({"webr": owner_queue}, [["webr", job_id, {**summary, "state": "test_verified", "checkpoint": "test_verified"}]])
        self.assertEqual([], owner_queue.dot_relay_batch("webr", 12))
        self.assertEqual("queued", owner_queue.get(job_id)["state"])
        self.assertEqual(0, self.effect_count())

    def test_owner_tick_reopens_only_jobs_with_new_exact_selection(self):
        job, _ = self.jobs.submit(request())
        candidate = Worker(self.jobs, self.credentials.keys, [], {})
        self.assertEqual("owner_selection_missing", list(candidate.run_due())[0]["reason"])
        self.assertEqual([], list(candidate.run_due()))
        wrong_head = Worker(self.jobs, self.credentials.keys, [{**self.approval, "commit_sha": "b" * 40}], {})
        self.assertEqual([], list(wrong_head.run_due()))

        check = Mock(side_effect=Blocked("notebook_testgo_readback"))
        approved = Worker(self.jobs, self.credentials.keys, [self.approval], {"notebook.preview": check})
        with (patch("owned_publication_workers.exact_repo"),
              patch.dict("owned_publication_workers.BUILD", {"notebook.preview": notebook_fixture})):
            resumed, = approved.run_due()
            self.assertEqual((job["job_id"], "blocked", "validated", "notebook_testgo_readback"),
                             (resumed["job_id"], resumed["state"], resumed["checkpoint"], resumed["reason"]))
            self.assertEqual([], list(approved.run_due()))
            check.assert_called_once()
        self.assertEqual(0, self.effect_count())

    def test_dot_credentials_cannot_reuse_owner_tokens_or_enable_unbound_apps(self):
        duplicate = {"webr": {"read": self.tokens["webr"]["read"], "submit": secrets.token_hex(32)}}
        with self.assertRaisesRegex(ValueError, "distinct per-app"):
            Credentials(self.tokens, duplicate)
        unbound = {"statground": {"read": secrets.token_hex(32), "submit": secrets.token_hex(32)}}
        with self.assertRaisesRegex(ValueError, "invalid Dot role"):
            Credentials(self.tokens, unbound)

    def test_signature_rejects_tampering(self):
        job, _ = self.jobs.submit(request())
        key = self.credentials.keys["webr"]
        receipt = signed_receipt(key, job, "validated", {"checked": True})
        self.assertEqual("validated", verify_receipt(key, receipt)["stage"])
        receipt["evidence"]["checked"] = False
        with self.assertRaisesRegex(Blocked, "signature"):
            verify_receipt(key, receipt)

    def test_exact_readback_gate_restart_two_submitters_and_single_handoff(self):
        job, _ = self.jobs.submit(request())
        verification = {"ready": False, "after_handoff_ready": False}
        def check(_req, _approval, _artifact):
            if not verification["ready"] or self.effect_count() and not verification["after_handoff_ready"]:
                raise Blocked("notebook_testgo_readback")
            return {"origin": notebook.TESTGO, "checks": ["list", "title_search", "detail", "r_output", "sitemap"]}
        worker = Worker(self.jobs, self.credentials.keys, [self.approval], {"notebook.preview": check})
        with (patch("owned_publication_workers.exact_repo"),
              patch.dict("owned_publication_workers.BUILD", {"notebook.preview": notebook_fixture})):
            waiting = worker.run(job["job_id"])
            self.assertEqual(("blocked", "validated"), (waiting["state"], waiting["checkpoint"]))
            evidence = waiting["receipt"]["evidence"]
            publish = request(job_type="notebook.publish", idempotency_key="daily-publish-1214",
                              artifact_sha256=evidence["artifact_sha256"], manifest_sha256=evidence["manifest_sha256"],
                              expected_parent_generation=PARENT)
            release, _ = self.jobs.submit(publish)
            self.assertEqual("test_verification_missing", worker.run(release["job_id"])["reason"])
            self.assertEqual(0, self.effect_count())
            verification["ready"] = True
            self.assertEqual("test_verified", worker.run(job["job_id"], retry=True)["state"])
            mismatch, _ = self.jobs.submit({**publish, "idempotency_key": "wrong-digest-1214",
                                           "artifact_sha256": "d" * 64})
            self.assertEqual("test_proof_digest_mismatch", worker.run(mismatch["job_id"])["reason"])
            wrong_parent, _ = self.jobs.submit({**publish, "idempotency_key": "wrong-parent-1214",
                                               "expected_parent_generation": "e" * 64})
            self.assertEqual("expected_parent_generation_conflict", worker.run(wrong_parent["job_id"])["reason"])
            self.assertEqual(0, self.effect_count())
            with service(self.jobs, self.credentials) as origin, ThreadPoolExecutor(max_workers=6) as workers:
                aliases = [{**publish, "idempotency_key": "producer-replay-" + str(i)} for i in range(6)]
                replies = list(workers.map(lambda body: self.call(origin, API_PATH, "webr", "submit", body), aliases))
                self.assertTrue(all(code == 200 and value["job_id"] == release["job_id"] for code, value in replies))
                workers_run = list(workers.map(lambda _: worker.run(release["job_id"], retry=True), range(6)))
            self.assertTrue(any(out and out["checkpoint"] == "applied" and out["state"] == "blocked" for out in workers_run))
            self.assertEqual(1, self.effect_count())
            verification["after_handoff_ready"] = True
            fresh_worker = Worker(Jobs(self.root), self.credentials.keys, [self.approval], {"notebook.preview": check})
            recovered = fresh_worker.run(release["job_id"], retry=True)
            self.assertEqual("live_verified", recovered["state"])
            self.assertEqual("test-shadow", recovered["receipt"]["evidence"]["handoff"]["mode"])
            self.assertEqual(1, self.effect_count())
            self.assertEqual(recovered, self.jobs.submit(publish)[0])

    def test_existing_notebook_reader_requires_correct_r_results(self):
        job, _ = self.jobs.submit(request())
        from owned_publication_workers import materialize_artifact, notebook_input
        with patch.dict("owned_publication_workers.BUILD", {"notebook.preview": notebook_fixture}):
            artifact = materialize_artifact(self.jobs, job, self.approval)
        row, _ = notebook_input(job["request"], artifact)
        path = f"/webr/notebook/view/{row['uuid_share']}/"
        entry = {"title": row["title"], "description": row["description"],
                 **{field: json.loads(row[field]) for field in notebook.FIELDS}}
        listing = {"list": {"0": {"title": row["title"], "url": path}}}
        ns = 'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'
        index = f'<sitemapindex {ns}><sitemap><loc>{notebook.TESTGO}/sitemap_notebook.xml</loc></sitemap></sitemapindex>'
        shard = f'<urlset {ns}><url><loc>{notebook.TESTGO}{path}</loc></url></urlset>'
        def read(url, fields=None):
            responses = {"/community/notebook/": b"<html>List</html>", path: b"<html>Notebook</html>",
                         "/webr/ajax_get_notebook_data/": canonical({"ok": True, "can_edit": False, "item": entry}),
                         "/blank/ajax_board/get_article_list/": canonical(listing),
                         "/sitemap_notebook_index.xml": index.encode(), "/sitemap_notebook.xml": shard.encode()}
            return responses[url.removeprefix(notebook.TESTGO)]
        with patch.object(notebook, "public_response", side_effect=read):
            self.assertIn("r_output", verify_notebook(job["request"], {}, artifact)["checks"])
            entry["data_rcode_result"] = []
            with self.assertRaisesRegex(Blocked, "testgo_readback"):
                verify_notebook(job["request"], {}, artifact)
            entry["data_rcode_result"] = json.loads(row["data_rcode_result"])
            listing["list"] = {}
            with self.assertRaisesRegex(Blocked, "testgo_readback"):
                verify_notebook(job["request"], {}, artifact)

    def test_receipt_binds_artifact_and_cannot_be_reused_on_the_live_lane(self):
        job, _ = self.jobs.submit(request())
        def verified(*_args):
            return {"origin": notebook.TESTGO}
        worker = Worker(self.jobs, self.credentials.keys, [self.approval], {"notebook.preview": verified})
        with (patch("owned_publication_workers.exact_repo"),
              patch.dict("owned_publication_workers.BUILD", {"notebook.preview": notebook_fixture})):
            ready = worker.run(job["job_id"])
            self.assertEqual("test_verified", ready["state"])
            proof = ready["receipt"]["evidence"]
            body = request(job_type="notebook.publish", artifact_sha256=proof["artifact_sha256"],
                           manifest_sha256=proof["manifest_sha256"], expected_parent_generation=PARENT,
                           idempotency_key="test-handoff-other-lane")
            release, _ = self.jobs.submit(body)
            live_worker = Worker(self.jobs, self.credentials.keys, [self.approval])
            self.assertEqual("test_proof_digest_mismatch", live_worker.run(release["job_id"])["reason"])
            archive = self.root / "artifacts" / job["job_id"] / "artifact.zip"
            archive.write_bytes(archive.read_bytes() + b"edited")
            self.assertEqual("artifact_digest_mismatch", worker.run(release["job_id"], retry=True)["reason"])
            self.assertEqual(0, self.effect_count())

    def test_l0_and_existing_schedule_are_required(self):
        with self.assertRaisesRegex(Blocked, "community_l0_required"):
            verify_l0([{"publication_gate": "l0_original_required"}], self.root)
        path = self.root / "requests.json"
        path.touch(mode=0o600)
        path.write_bytes(canonical([request()]))
        from datetime import datetime
        self.assertEqual([], list(scheduled_requests(path, datetime.fromisoformat("2026-12-14T09:29:00+09:00"))))
        self.assertEqual([request()], list(scheduled_requests(path, datetime.fromisoformat("2026-12-14T09:30:00+09:00"))))


if __name__ == "__main__":
    unittest.main()
