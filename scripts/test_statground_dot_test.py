from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from unittest.mock import Mock

from statground_dot_test import API_PATH, Receipt, canonical, request_handler


class StatgroundDotTest(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.receipt = Receipt(Path(temporary.name) / "receipt.sqlite3")
        identity = {"app": "statground", "schema": "owned-publication.request.v1",
                    "target_environment": "testgo", "job_type": "runtime.verify",
                    "repository": "statground/statground_go", "commit_sha": "c" * 40,
                    "content_ids": ["statground-test-connectivity"], "run_key": "2026-12-25T03:00:00+09:00"}
        self.case = {"job_id": sha256(canonical(identity)).hexdigest(),
                     "request": {**identity, "idempotency_key": "statground-test-verification"}}
        self.credentials = {"submit": "a" * 64, "read": "b" * 64}
        self.probe = Mock(return_value=True)
        handler = request_handler(self.case, self.credentials, self.receipt, self.probe)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        worker = Thread(target=self.server.serve_forever)
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def call(self, method, path, token=None, body=None):
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        with closing(HTTPConnection("127.0.0.1", self.server.server_port, timeout=3)) as client:
            client.request(method, path, canonical(body) if body is not None else None, headers=headers)
            response = client.getresponse()
            return response.status, json.loads(response.read())

    def test_scoped_submit_and_same_job_status(self):
        path = API_PATH + "/" + self.case["job_id"]
        request = self.case["request"]
        submit, read = self.credentials["submit"], self.credentials["read"]
        self.assertEqual(self.call("GET", path, read)[0], 404)
        self.assertEqual(self.call("POST", API_PATH, read, request)[0], 401)
        self.assertEqual(self.call("POST", API_PATH, submit, {**request, "target_environment": "prod"})[0], 403)
        status, created = self.call("POST", API_PATH, submit, request)
        self.assertEqual(status, 201)
        self.assertEqual(created["job_id"], self.case["job_id"])
        self.assertEqual(created["test"]["state"], "test_verified")
        self.assertEqual(self.call("POST", API_PATH, submit, request), (200, created))
        self.assertEqual(self.call("GET", path, read), (200, created))
        self.assertEqual(self.call("GET", path, submit)[0], 401)
        self.assertEqual(self.call("GET", API_PATH + "/" + "0" * 64, read)[0], 404)
        self.probe.assert_called_once()

    def test_unready_statground_does_not_record_a_verified_job(self):
        self.probe.return_value = False
        result = self.call("POST", API_PATH, self.credentials["submit"], self.case["request"])
        self.assertEqual(result, (503, {"error": "statground_test_not_ready"}))
        self.assertIsNone(self.receipt.get(self.case["job_id"]))


if __name__ == "__main__":
    unittest.main()
