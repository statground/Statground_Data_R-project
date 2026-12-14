from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import secrets
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from owned_publication import (API_PATH, REQUEST_SCHEMA, Blocked, Credentials, Jobs,
                               canonical, handler, signed_receipt, verify_receipt)
from owned_publication_workers import Worker, discover_notebook, scheduled_requests, verify_l0, verify_notebook
import publish_webr_editorial_notebook as notebook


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
def service(store, creds):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(store, creds))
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
