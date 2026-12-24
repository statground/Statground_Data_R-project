"""Accept the single registered, nonpublishing Statground TEST verification job."""

import argparse
from contextlib import closing
from datetime import datetime, timezone
from hashlib import sha256
from hmac import compare_digest
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import sqlite3
import ssl


API_PATH = "/internal/v1/dot/statground/jobs"
HEALTH_HOST = "testgo.statground.net"
ACCOUNTABLE_SOURCE = "statground/statground_go"
REQUEST_FIELDS = {"app", "schema", "target_environment", "job_type", "repository",
                  "commit_sha", "content_ids", "run_key", "idempotency_key"}
MAX_BODY = 4096


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def test_case(case):
    request = case["request"]
    expected = {
        "app": "statground",
        "schema": "owned-publication.request.v1",
        "target_environment": "testgo",
        "job_type": "runtime.verify",
        "repository": ACCOUNTABLE_SOURCE,
        "content_ids": ["statground-test-connectivity"],
    }
    if (set(case) != {"job_id", "request"} or set(request) != REQUEST_FIELDS
            or any(request[key] != value for key, value in expected.items())
            or not re.fullmatch(r"[a-f0-9]{40}", request["commit_sha"])
            or not request["idempotency_key"] or not request["run_key"]):
        raise ValueError("Only the registered synthetic Statground TEST job is accepted")
    identity = {key: value for key, value in request.items() if key != "idempotency_key"}
    if sha256(canonical(identity)).hexdigest() != case["job_id"]:
        raise ValueError("The registered Statground TEST job identity differs")
    return case


def testgo_ready():
    """Read the local Statground TEST application without following redirects."""
    with closing(HTTPConnection("127.0.0.1", 20003, timeout=5)) as conn:
        try:
            conn.request("GET", "/readyz", headers={"Host": HEALTH_HOST, "Accept": "application/json"})
            response = conn.getresponse()
            if response.status != 200 or response.headers.get_content_type() != "application/json":
                return False
            body = response.read(65537)
            return len(body) <= 65536 and json.loads(body).get("ok") is True
        except (OSError, HTTPException, ValueError, AttributeError):
            return False


class Receipt:
    def __init__(self, database):
        self.database = database
        with closing(sqlite3.connect(database)) as conn, conn:
            conn.execute("CREATE TABLE IF NOT EXISTS receipt (job_id TEXT PRIMARY KEY, payload BLOB NOT NULL)")

    def get(self, job_id):
        with closing(sqlite3.connect(self.database)) as conn:
            row = conn.execute("SELECT payload FROM receipt WHERE job_id = ?", (job_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def save(self, job_id, evidence):
        with closing(sqlite3.connect(self.database)) as conn, conn:
            created = conn.execute(
                "INSERT OR IGNORE INTO receipt VALUES (?, ?)", (job_id, canonical(evidence)),
            ).rowcount == 1
            row = conn.execute("SELECT payload FROM receipt WHERE job_id = ?", (job_id,)).fetchone()
        return json.loads(row[0]), created


def request_handler(case, credentials, receipt, probe=testgo_ready):
    case = test_case(case)
    if (set(credentials) != {"submit", "read"} or len(set(credentials.values())) != 2
            or not all(re.fullmatch(r"[a-f0-9]{64}", token) for token in credentials.values())):
        raise ValueError("Expected distinct scoped submit and status credentials")
    request = case["request"]
    job_id = case["job_id"]

    class API(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def respond(self, code, document):
            body = canonical(document)
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def authenticated(self, role):
            presented = self.headers.get("Authorization", "").encode("utf-8")
            return compare_digest(presented, ("Bearer " + credentials[role]).encode())

        def do_POST(self):
            if self.path != API_PATH:
                return self.respond(404, {"error": "not_found"})
            if not self.authenticated("submit"):
                return self.respond(401, {"error": "unauthorized"})
            length = self.headers.get("Content-Length", "")
            if (self.headers.get("Transfer-Encoding") or not length.isascii() or not length.isdigit()
                    or not 0 < int(length) <= MAX_BODY
                    or self.headers.get_content_type() != "application/json"):
                return self.respond(400, {"error": "invalid_body"})
            try:
                self.connection.settimeout(8)
                received = json.loads(self.rfile.read(int(length)))
            except (OSError, ValueError):
                return self.respond(400, {"error": "invalid_body"})
            if received != request:
                return self.respond(403, {"error": "unregistered_test_case"})
            existing = receipt.get(job_id)
            if existing:
                return self.respond(200, existing)
            if not probe():
                return self.respond(503, {"error": "statground_test_not_ready"})
            result, created = receipt.save(job_id, {
                "job_id": job_id, "request": request, "test": {
                    "state": "test_verified", "checkpoint": "test_verified",
                    "verified_at": datetime.now(timezone.utc).isoformat(),
                    "runtime_probe_http": 200,
                },
            })
            return self.respond(201 if created else 200, result)

        def do_GET(self):
            if self.path != API_PATH + "/" + job_id:
                return self.respond(404, {"error": "not_found"})
            if not self.authenticated("read"):
                return self.respond(401, {"error": "unauthorized"})
            result = receipt.get(job_id)
            return self.respond(200, result) if result else self.respond(404, {"error": "unsubmitted_job"})

    return API


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("case", "credentials", "state", "certificate", "key"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    case = json.loads(args.case.read_bytes())
    credentials = json.loads(args.credentials.read_bytes())
    handler = request_handler(case, credentials, Receipt(args.state))
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.minimum_version = ssl.TLSVersion.TLSv1_2
    tls.load_cert_chain(args.certificate, args.key)
    with ThreadingHTTPServer(("192.168.0.8", 19083), handler) as server:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
