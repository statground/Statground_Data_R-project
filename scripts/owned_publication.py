"""Owner-only, test-scoped publication requests and signed checkpoints."""

import argparse
from contextlib import closing
from datetime import datetime, timezone
import fcntl
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from zoneinfo import ZoneInfo


REQUEST_SCHEMA = "owned-publication.request.v1"
RECEIPT_SCHEMA = "owned-publication.receipt.v1"
RULES = {
    ("webr", "notebook.preview"): ("testgo", "statground/web-r_contents", "09:30"),
    ("webr", "notebook.publish"): ("testgo", "statground/web-r_contents", "09:30"),
    ("webr", "community.review"): ("testgo", "statground/web-r_contents", "18:30"),
    ("webr", "community.publish"): ("testgo", "statground/web-r_contents", "18:30"),
    ("webr", "community.digest"): ("testgo", "statground/Statground_Data_R-project", "16:51"),
    ("webr", "community.digest.apply"): ("testgo", "statground/Statground_Data_R-project", "16:51"),
    ("mirtype", "editorial.prepare"): ("test", "statground/mirtype_contents", "09:00"),
    ("mirtype", "editorial.publish"): ("test", "statground/mirtype_contents", "09:00"),
}
SOURCE_JOB = {"notebook.publish": "notebook.preview", "community.publish": "community.review",
              "community.digest.apply": "community.digest",
              "editorial.publish": "editorial.prepare"}
REQUEST_FIELDS = {"schema", "app", "job_type", "target_environment", "run_key", "repository",
                  "commit_sha", "content_ids", "idempotency_key"}
PUBLICATION_FIELDS = {"artifact_sha256", "manifest_sha256", "expected_parent_generation"}
STATES = ("queued", "running", "validated", "test_verified", "applied", "live_verified")
ID = re.compile(r"[a-z0-9][a-z0-9-]{0,159}")
HEX = re.compile(r"[a-f0-9]{64}")
KEY = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._:-]{7,159}")
STAMP = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:00\+09:00")
API_PATH = "/internal/v1/jobs"
DOT_PATH = "/internal/v1/dot"
DOT_JOBS = {"webr": frozenset({"notebook.preview", "community.review"}),
            "mirtype": frozenset({"editorial.prepare"})}
DOT_ROUTE = re.compile(re.escape(DOT_PATH) + r"/([a-z]+)/jobs(?:/([a-f0-9]{64}))?")
PUBLIC_REASON = re.compile(r"[a-z][a-z0-9_]{0,63}")
MAX_REQUEST = 24 * 1024


class RequestError(ValueError):
    pass


class Conflict(RequestError):
    pass


class Blocked(Exception):
    """A known unmet publication prerequisite."""


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def digest(body):
    return hashlib.sha256(body).hexdigest()


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def strict_json(body):
    def unique(pairs):
        result = {}
        for name, value in pairs:
            if name in result:
                raise RequestError("duplicate_json_field")
            result[name] = value
        return result

    return json.loads(body, object_pairs_hook=unique)


def matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def normalize(body):
    if not isinstance(body, dict) or not all(isinstance(body.get(k), str) for k in REQUEST_FIELDS - {"content_ids"}):
        raise RequestError("invalid_request")
    app, kind = body["app"], body["job_type"]
    rule = RULES.get((app, kind))
    fields = REQUEST_FIELDS | PUBLICATION_FIELDS if kind in SOURCE_JOB else REQUEST_FIELDS
    if rule is None or set(body) != fields or body["schema"] != REQUEST_SCHEMA:
        raise RequestError("unregistered_job")
    if (body["target_environment"], body["repository"]) != rule[:2]:
        raise RequestError("unregistered_environment_or_repository")
    if not matches(STAMP, body["run_key"]):
        raise RequestError("invalid_run_key")
    try:
        run_at = datetime.fromisoformat(body["run_key"]).astimezone(ZoneInfo("Asia/Seoul"))
    except ValueError:
        raise RequestError("invalid_run_key") from None
    if run_at.strftime("%H:%M") != rule[2]:
        raise RequestError("unregistered_schedule")
    ids = body["content_ids"]
    if (not isinstance(ids, list) or not 1 <= len(ids) <= 100 or not all(matches(ID, item) for item in ids)
            or len(set(ids)) != len(ids) or kind.startswith("notebook.") and len(ids) != 1):
        raise RequestError("invalid_content_ids")
    if not re.fullmatch(r"[a-f0-9]{40}", body["commit_sha"]) or not matches(KEY, body["idempotency_key"]):
        raise RequestError("invalid_commit_or_idempotency_key")
    if kind in {"community.digest", "community.digest.apply"} and (
            ids != ["r-community-daily-digest"]
            or body["idempotency_key"] != f"{kind.replace('.', '-')}:{run_at.date().isoformat()}"):
        raise RequestError("invalid_digest_slot_identity")
    if kind in SOURCE_JOB and not all(matches(HEX, body[name]) for name in PUBLICATION_FIELDS):
        raise RequestError("invalid_publication_hashes")
    return {**body, "content_ids": sorted(ids)}


def signed_receipt(key, job, stage, evidence):
    payload = {
        "schema": RECEIPT_SCHEMA, "job_id": job["job_id"], "request": job["request"],
        "stage": stage, "observed_at": timestamp(), "evidence": evidence,
    }
    return {**payload, "signature": hmac.digest(key, canonical(payload), "sha256").hex()}


def verify_receipt(key, record):
    if not isinstance(record, dict) or record.get("schema") != RECEIPT_SCHEMA or not matches(HEX, record.get("signature")):
        raise Blocked("invalid_receipt")
    body = {k: v for k, v in record.items() if k != "signature"}
    if not hmac.compare_digest(record["signature"], hmac.digest(key, canonical(body), "sha256").hex()):
        raise Blocked("invalid_receipt_signature")
    if body["job_id"] != digest(canonical(body["request"])):
        raise Blocked("invalid_receipt_identity")
    return body


def private_path(path, *, directory=False):
    mode = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    if not kind(mode.st_mode) or mode.st_uid != os.getuid() or mode.st_mode & 0o077:
        raise ValueError("owner-private path required")
    return path


class Jobs:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(mode=0o700, exist_ok=True)
        private_path(self.root, directory=True)
        self.db = self.root / "jobs.sqlite3"
        if not self.db.exists():
            try:
                fd = os.open(self.db, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
            except FileExistsError:
                pass
            else:
                os.close(fd)
        private_path(self.db)
        with closing(self.connect()) as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS jobs(
                    id TEXT PRIMARY KEY, request BLOB NOT NULL, state TEXT NOT NULL,
                    checkpoint TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                    reason TEXT, receipt BLOB
                );
                CREATE TABLE IF NOT EXISTS request_keys(
                    key TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id)
                );
                CREATE TABLE IF NOT EXISTS dot_test_status(
                    job_id TEXT PRIMARY KEY REFERENCES jobs(id), summary BLOB NOT NULL, checked_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shadow_heads(lane TEXT PRIMARY KEY, generation TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS shadow_handoffs(
                    identity TEXT PRIMARY KEY, lane TEXT NOT NULL, generation TEXT NOT NULL,
                    parent TEXT NOT NULL, payload BLOB NOT NULL, applied_at TEXT NOT NULL
                );
            """)

    def connect(self):
        db = sqlite3.connect(self.db, timeout=8)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        return db

    @staticmethod
    def row(row):
        if row is None:
            return None
        return {
            "job_id": row["id"], "request": json.loads(row["request"]), "state": row["state"],
            "checkpoint": row["checkpoint"], "reason": row["reason"], "updated_at": row["updated_at"],
            "receipt": json.loads(row["receipt"]) if row["receipt"] else None,
        }

    def submit(self, request):
        body = normalize(request)
        key = body.pop("idempotency_key")
        job_id = digest(canonical(body))
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            binding = db.execute("SELECT job_id FROM request_keys WHERE key=?", (key,)).fetchone()
            if binding and binding["job_id"] != job_id:
                raise Conflict("idempotency_conflict")
            now = timestamp()
            created = db.execute(
                "INSERT OR IGNORE INTO jobs VALUES(?,?,'queued','queued',?,?,NULL,NULL)",
                (job_id, canonical(body), now, now),
            ).rowcount == 1
            db.execute("INSERT OR IGNORE INTO request_keys VALUES(?,?)", (key, job_id))
            return self.row(db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()), created

    def get(self, job_id):
        with closing(self.connect()) as db:
            return self.row(db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone())

    def pending(self):
        with closing(self.connect()) as db:
            return [row["id"] for row in db.execute(
                "SELECT id FROM jobs WHERE state IN ('queued','running','applied') "
                "OR (state='validated' AND COALESCE(json_extract(CAST(receipt AS TEXT),'$.evidence.review_only'),0)=0) "
                "OR (state='test_verified' AND json_extract(CAST(request AS TEXT),'$.artifact_sha256') IS NOT NULL) "
                "ORDER BY created_at,id"
            )]

    def dot_relay_batch(self, app, limit):
        with closing(self.connect()) as db:
            rows = db.execute(
                "SELECT j.id,j.request FROM jobs j LEFT JOIN dot_test_status t ON j.id=t.job_id "
                "WHERE json_extract(CAST(j.request AS TEXT),'$.app')=? "
                "AND COALESCE(json_extract(CAST(t.summary AS TEXT),'$.state'),'') NOT IN ('test_verified','live_verified') "
                "ORDER BY COALESCE(t.checked_at,''),j.created_at,j.id LIMIT ?", (app, limit),
            )
            return [(row["id"], json.loads(row["request"])) for row in rows]

    def dot_test_status(self, job_id):
        with closing(self.connect()) as db:
            row = db.execute("SELECT summary,checked_at FROM dot_test_status WHERE job_id=?", (job_id,)).fetchone()
            return {**json.loads(row["summary"]), "checked_at": row["checked_at"]} if row else None

    def record_dot_test_status(self, job_id, summary):
        with closing(self.connect()) as db, db:
            db.execute(
                "INSERT INTO dot_test_status VALUES(?,?,?) "
                "ON CONFLICT(job_id) DO UPDATE SET checked_at=excluded.checked_at,summary=CASE "
                "WHEN json_extract(CAST(excluded.summary AS TEXT),'$.reason')='test_intake_unavailable' "
                "AND json_extract(CAST(dot_test_status.summary AS TEXT),'$.state')<>'queued' "
                "THEN dot_test_status.summary ELSE excluded.summary END",
                (job_id, canonical(summary), timestamp()),
            )

    def waiting_for_owner_selection(self):
        with closing(self.connect()) as db:
            rows = db.execute(
                "SELECT id,request FROM jobs WHERE state='blocked' AND checkpoint='queued' "
                "AND reason='owner_selection_missing' ORDER BY created_at,id"
            )
            return [(row["id"], json.loads(row["request"])) for row in rows]

    def advance(self, job, state, receipt=None, reason=None):
        old = job["checkpoint"]
        checkpoint = old if state in {"failed", "blocked"} else state
        if checkpoint != old and STATES.index(checkpoint) != STATES.index(old) + 1:
            raise RuntimeError("invalid_checkpoint_transition")
        with closing(self.connect()) as db, db:
            changed = db.execute(
                "UPDATE jobs SET state=?, checkpoint=?, updated_at=?, reason=?, receipt=COALESCE(?,receipt) "
                "WHERE id=? AND state=? AND checkpoint=? AND updated_at=?",
                (state, checkpoint, timestamp(), reason, canonical(receipt) if receipt else None,
                 job["job_id"], job["state"], old, job["updated_at"]),
            ).rowcount
            if changed != 1:
                raise Conflict("job_checkpoint_changed")
        return self.get(job["job_id"])

    def evidence(self, request):
        lookup = {name: value for name, value in request.items() if name not in PUBLICATION_FIELDS}
        lookup["job_type"] = SOURCE_JOB[request["job_type"]]
        predecessor = self.get(digest(canonical(lookup)))
        if not predecessor or predecessor["state"] != "test_verified":
            raise Blocked("test_verification_missing")
        return predecessor["receipt"]

    def lock(self, job_id):
        path = self.root / (job_id + ".lock")
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        stream = os.fdopen(fd, "wb")
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            stream.close()
            return None
        return stream

    def shadow_handoff(self, request, payload, initial_generation):
        """Atomically hand off one immutable input without touching the production feed."""
        lane = request["app"] + ":" + request["job_type"]
        identity = digest(canonical({k: v for k, v in request.items() if k not in PUBLICATION_FIELDS}))
        generation = digest(canonical(payload))
        parent = request["expected_parent_generation"]
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            prior = db.execute("SELECT * FROM shadow_handoffs WHERE identity=?", (identity,)).fetchone()
            if prior:
                if prior["payload"] != canonical(payload) or prior["parent"] != parent:
                    raise Blocked("publication_identity_conflict")
                return {"generation": prior["generation"], "applied_at": prior["applied_at"]}
            db.execute("INSERT OR IGNORE INTO shadow_heads VALUES(?,?)", (lane, initial_generation))
            current = db.execute("SELECT generation FROM shadow_heads WHERE lane=?", (lane,)).fetchone()[0]
            if current != parent:
                raise Blocked("expected_parent_generation_conflict")
            now = timestamp()
            db.execute("INSERT INTO shadow_handoffs VALUES(?,?,?,?,?,?)",
                       (identity, lane, generation, parent, canonical(payload), now))
            db.execute("UPDATE shadow_heads SET generation=? WHERE lane=?", (generation, lane))
        return {"generation": generation, "applied_at": now}


class Credentials:
    def __init__(self, config, dot=None, *, dot_only=False):
        self.roles = []
        fingerprints = set()
        for app, roles in config.items():
            if app not in {rule[0] for rule in RULES} or set(roles) != {"read", "submit", "receipt_key"}:
                raise ValueError("invalid role configuration")
            for role, token in roles.items():
                if not matches(HEX, token) or token in fingerprints:
                    raise ValueError("distinct per-app credentials required")
                fingerprints.add(token)
                if role != "receipt_key":
                    self.roles.append((app, role, token))
        self.keys = {app: bytes.fromhex(roles["receipt_key"]) for app, roles in config.items()}
        if dot is None:
            dot = {}
        if not isinstance(dot, dict):
            raise ValueError("invalid Dot credential configuration")
        for app, roles in dot.items():
            if (app not in DOT_JOBS or not (dot_only or app in config)
                    or not isinstance(roles, dict) or set(roles) != {"read", "submit"}):
                raise ValueError("invalid Dot role configuration")
            for role, token in roles.items():
                if not matches(HEX, token) or token in fingerprints:
                    raise ValueError("distinct per-app credentials required")
                fingerprints.add(token)
                self.roles.append((app, "dot_" + role, token))

    def lookup(self, header, role):
        if not header or not header.startswith("Bearer "):
            return None
        token = header[7:]
        if not matches(HEX, token):
            return None
        return next((app for app, access, expected in self.roles
                     if hmac.compare_digest(token, expected) and access == role), None)


def public_job(job):
    return {"schema": "owned-publication.state.v1", **{k: v for k, v in job.items() if k != "receipt"},
            "receipt_available": job["receipt"] is not None}


def dot_job(job):
    status = public_job(job)
    if status["reason"] and not matches(PUBLIC_REASON, status["reason"]):
        status["reason"] = "owner_review_required"
    return status


def handler(jobs, credentials, dot_states=None):
    class API(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def respond(self, status, payload):
            body = canonical(payload)
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            route = DOT_ROUTE.fullmatch(self.path)
            if route:
                if route[2] is not None or route[1] not in DOT_JOBS:
                    return self.respond(404, {"error": "not_found"})
            elif self.path != API_PATH or jobs is None:
                return self.respond(404, {"error": "not_found"})
            role = "dot_submit" if route else "submit"
            app = credentials.lookup(self.headers.get("Authorization"), role)
            if app is None:
                return self.respond(401, {"error": "unauthorized"})
            if route and route[1] != app:
                return self.respond(403, {"error": "app_scope"})
            try:
                length, = self.headers.get_all("Content-Length", [])
                if (self.headers.get("Transfer-Encoding") or not length.isascii() or not length.isdecimal()
                        or not 0 < int(length) <= MAX_REQUEST or self.headers.get_content_type() != "application/json"):
                    raise RequestError("invalid_body")
                self.connection.settimeout(10)
                data = normalize(strict_json(self.rfile.read(int(length))))
                if data["app"] != app:
                    return self.respond(403, {"error": "app_scope"})
                if route:
                    if data["job_type"] not in DOT_JOBS[app]:
                        return self.respond(403, {"error": "job_scope"})
                    data["idempotency_key"] = "dot:" + app + ":" + digest(data["idempotency_key"].encode("ascii"))
                store = dot_states[app] if route and dot_states is not None else jobs
                job, created = store.submit(data)
                if route:
                    return self.respond(202 if created else 200, dot_job(job))
                self.respond(201 if created else 200, public_job(job))
            except Conflict:
                self.respond(409, {"error": "idempotency_conflict"})
            except (ValueError, UnicodeError, TimeoutError):
                self.respond(400, {"error": "invalid_request"})

        def do_GET(self):
            route = DOT_ROUTE.fullmatch(self.path)
            if route:
                if route[1] not in DOT_JOBS or route[2] is None:
                    return self.respond(404, {"error": "not_found"})
                app = credentials.lookup(self.headers.get("Authorization"), "dot_read")
                if app is None:
                    return self.respond(401, {"error": "unauthorized"})
                store = dot_states[app] if dot_states is not None else jobs
                job = store.get(route[2]) if route[1] == app else None
                if not job or job["request"]["app"] != app or job["request"]["job_type"] not in DOT_JOBS[app]:
                    return self.respond(404, {"error": "not_found"})
                status = dot_job(job)
                observed = store.dot_test_status(job["job_id"])
                if observed is not None:
                    status["test"] = observed
                return self.respond(200, status)
            path = re.fullmatch(API_PATH + r"/([a-f0-9]{64})(/receipt)?", self.path)
            if not path or jobs is None:
                return self.respond(404, {"error": "not_found"})
            app = credentials.lookup(self.headers.get("Authorization"), "read")
            if app is None:
                return self.respond(401, {"error": "unauthorized"})
            job = jobs.get(path[1])
            if job is None or job["request"]["app"] != app:
                return self.respond(404, {"error": "not_found"})
            if path[2] and job["receipt"] is None:
                return self.respond(404, {"error": "receipt_pending"})
            self.respond(200, job["receipt"] if path[2] else public_job(job))

    return API


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path)
    parser.add_argument("--credentials", type=Path)
    parser.add_argument("--dot-states", type=Path, help="private per-app state bindings for Dot-only intake")
    parser.add_argument("--dot-credentials", type=Path, help="private credentials for TEST-only Dot intake")
    parser.add_argument("--port", type=int, default=9081)
    args = parser.parse_args()
    os.umask(0o077)
    dot = strict_json(private_path(args.dot_credentials).read_bytes()) if args.dot_credentials else None
    if args.dot_states:
        if args.state or args.credentials or not dot:
            parser.error("Dot-only intake requires Dot state and credentials files")
        bindings = strict_json(private_path(args.dot_states).read_bytes())
        if not isinstance(bindings, dict) or set(bindings) != set(dot):
            parser.error("Dot state and credential apps must match")
        paths = [Path(value) for value in bindings.values()]
        if any(not path.is_absolute() for path in paths) or len(set(path.resolve() for path in paths)) != len(paths):
            parser.error("Dot state directories must be distinct absolute paths")
        credentials = Credentials({}, dot, dot_only=True)
        states = {app: Jobs(Path(root)) for app, root in bindings.items()}
        api = handler(None, credentials, states)
    else:
        if not args.state or not args.credentials:
            parser.error("owner API requires state and credentials files")
        credentials = Credentials(strict_json(private_path(args.credentials).read_bytes()), dot)
        api = handler(Jobs(args.state), credentials)
    with ThreadingHTTPServer(("127.0.0.1", args.port), api) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
