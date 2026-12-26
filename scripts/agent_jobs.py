"""Closed TEST job registry and bounded local projection of owner receipts."""

import fcntl
import hashlib
import json
import os
import re
import sqlite3
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path

from owned_publication import canonical, normalize
from statground_dot_test import test_case

# These entries have no executable handler. Changing eligibility requires new code.
DEFERRED = (
    ("statground", "adpick.catalog", "catalog"),
    ("statground", "gmarket.enrich", "crawler+load_ack"),
    ("statground", "inflearn.refresh", "source+translation+public_freshness"),
    ("statground", "google_books.inbound", "ready+lookup"),
    ("statground", "open_library.inbound", "editions"),
    ("webr", "r.package", "packages"),
    ("webr", "r.social", "social"),
    ("webr", "r.community", "community"),
    ("webr", "r.digest", "digest"),
    ("webr", "youtube.availability", "availability"),
    ("webr", "r.cdn", "manifest+consumer"),
    ("webr", "r.publish", "natural_schedule+qualified_reader+public"),
    ("webr", "webr.runtime", "probe+seo"),
    ("webr", "webr.assets", "secure_assets"),
    ("statground", "shopping.runtime", "shopping"),
    ("mirtype", "mirtype.runtime", "probe+home"),
    ("platform", "collected.runtime", "freshness"),
    ("platform", "cdn.contract", "bytes+headers+consumer"),
    ("webr", "admin.snapshot", "completed_parent"),
    ("statground", "shopping.exception", "excluded"),
)
EXPECTED = {
    "webr": ("testgo", "community.review"),
    "mirtype": ("test", "editorial.prepare"),
    "statground": ("testgo", "runtime.verify"),
}
CAPABILITIES = {"read", "submit", "snapshot", "evidence"}
VERSION = "owned-publication.request.v1"
STATES = {"queued", "running", "validated", "test_verified", "blocked", "failed", "reconcile_required"}
REASONS = {
    "owner_selection_missing",
    "test_intake_unavailable",
    "owner_review_required",
    "qualified_reader_epoch_changed",
    "verification_failed",
    "validation_failed",
}
MAX_POSTS = 2
ADAPTER_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
# Pin the reviewed protocol implementations. Runtime attestation is a separate observation.
OWNER_SOURCES = {
    "statground": "4ac8e3d597f57910e3a9335d45b1ebc92296c63b",
    "webr": "e7a400d473042ecaca69c5aac3d12ba4b2399e63",
    "mirtype": "e7a400d473042ecaca69c5aac3d12ba4b2399e63",
}


def now():
    return datetime.now(timezone.utc).isoformat()


def identity(request):
    """Preserve the existing owner ID. Job type fixes mode for each admitted case."""
    data = {k: v for k, v in request.items() if k != "idempotency_key"}
    data["content_ids"] = sorted(data["content_ids"])
    return hashlib.sha256(canonical(data)).hexdigest()


def operation_key(job_type, mode, slot, target, environment, revision):
    """For future jobs with multiple modes. Never replace an existing owner ID."""
    normalized = sorted(target) if isinstance(target, list) else target
    return hashlib.sha256(canonical([job_type, mode, slot, normalized, environment, revision])).hexdigest()


def definition(service, case):
    request = case["request"]
    return {
        "service": service,
        "job_type": request["job_type"],
        "mode": "verify",
        "environment": request["target_environment"],
        "assigned": "scoped_principal",
        "approval": "owner_registered",
        "schedule": "paused",
        "production": False,
        "executor": "statground_dot_test" if service == "statground" else "owned_publication",
        "version": VERSION,
        "owner_contract_source": OWNER_SOURCES[service],
        "input": ["job_type"],
        "next": ["get_job_status", "get_job_result"],
        "scope": "registered_case",
        "concurrency": 1,
        "timeout_seconds": 10,
        "max_posts": MAX_POSTS,
        "retry": "read_before_repeat",
        "permission": "submit",
        "enabled": True,
        "validator": "test_verified+runtime_probe" if service == "statground" else "test_verified+receipt",
        "scheduled_at": request["run_key"],
        "revision": request["commit_sha"],
        "target": request["content_ids"],
        "resource": service + ":" + request["target_environment"],
        "operation_key": operation_key(
            request["job_type"],
            "verify",
            request["run_key"],
            sorted(request["content_ids"]),
            request["target_environment"],
            request["commit_sha"],
        ),
    }


def registry(cases):
    jobs = {}
    for service, case in cases.items():
        if service == "statground":
            test_case(case)
        else:
            normalize(case["request"])
        entry = definition(service, case)
        jobs[entry["job_type"]] = entry
    for i, (service, kind, validator) in enumerate(DEFERRED, 1):
        jobs[kind] = {
            "service": service,
            "job_type": kind,
            "workflow": f"{i:02}",
            "enabled": False,
            "production": False,
            "schedule": "excluded" if i == 20 else "paused",
            "assigned": "unassigned",
            "validator": validator,
            "permission": "none",
        }
    return jobs


def qualifies(kind, evidence):
    """Read-only evaluation of migration fixtures. No activation or dispatch."""
    validator = next((v for _, k, v in DEFERRED if k == kind), "excluded")
    if validator == "excluded" or evidence.get("reason") == "qualified_reader_epoch_changed":
        return False
    return all(evidence.get(stage) is True for stage in validator.split("+"))


def profile_map(entries, services):
    profiles = {}
    for entry in entries:
        key = (entry["subject"], entry["client_id"])
        actor = entry["principal"]
        grants = entry["services"]
        if (
            set(entry) != {"subject", "client_id", "principal", "services"}
            or not all(isinstance(s, str) and s for s in key)
            or key in profiles
            or not re.fullmatch(r"[a-z][a-z0-9_.-]{0,47}", actor)
            or not grants
            or not set(grants) <= set(services) | {"platform"}
            or any(
                not isinstance(rights, list) or not set(rights) <= CAPABILITIES or "read" not in rights
                for rights in grants.values()
            )
        ):
            raise ValueError("Invalid service grant")
        profiles[key] = (actor, grants)
    return profiles


class Busy(Exception):
    pass


class Journal:
    """Single ingress host. Owner is authoritative. Persist intent before any POST."""

    def __init__(self, store):
        self.store = store
        with closing(store.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS mcp_projection (
                job_id TEXT PRIMARY KEY, resource TEXT NOT NULL, active INTEGER NOT NULL,
                projection TEXT NOT NULL)""")
            db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS mcp_active_resource
                          ON mcp_projection(resource) WHERE active=1""")

            db.execute("""CREATE TABLE IF NOT EXISTS mcp_callers (
                job_id TEXT NOT NULL, actor TEXT NOT NULL, PRIMARY KEY(job_id, actor))""")

    def record_actor(self, job_id, actor):
        with closing(self.store.connect()) as db, db:
            db.execute("INSERT OR IGNORE INTO mcp_callers VALUES(?,?)", (job_id, actor))

    @contextmanager
    def guard(self, resource):
        name = hashlib.sha256(resource.encode()).hexdigest()
        path = Path(self.store.file).with_suffix(".lock." + name)
        fd = os.open(path, os.O_CREAT | os.O_NOFOLLOW | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Busy from None
            yield
        finally:
            os.close(fd)

    def get(self, job_id):
        with closing(self.store.connect()) as db:
            row = db.execute("SELECT projection FROM mcp_projection WHERE job_id=?", (job_id,)).fetchone()
            if not row:
                return None
            actors = db.execute(
                "SELECT actor FROM mcp_callers WHERE job_id=? ORDER BY rowid LIMIT 32", (job_id,)
            ).fetchall()
        return {**json.loads(row[0]), "actors": [item[0] for item in actors]}

    def save(self, job_id, resource, row):
        active = row["state"] not in {"test_verified", "failed", "cancelled"}
        try:
            with closing(self.store.connect()) as db, db:
                db.execute(
                    """INSERT INTO mcp_projection VALUES(?,?,?,?)
                    ON CONFLICT(job_id) DO UPDATE SET active=excluded.active, projection=excluded.projection""",
                    (job_id, resource, active, json.dumps({k: v for k, v in row.items() if k != "actors"})),
                )
        except sqlite3.IntegrityError:
            raise Busy from None


def project(case, item, status):
    """Only expose reviewed fields. Ingress acceptance and TEST verification differ."""
    request = case["request"]
    service = request["app"]
    if (
        item["job_id"] != case["job_id"]
        or identity(item["request"]) != case["job_id"]
        or item["request"]["target_environment"] != EXPECTED[service][0]
    ):
        raise ValueError("Unexpected owner identity")
    test = item.get("test", {})
    target = test or item
    state = target["state"]
    checkpoint = target["checkpoint"]
    if state not in STATES or checkpoint not in STATES:
        raise ValueError("Unexpected checkpoint")
    result = {
        "service": service,
        "environment": request["target_environment"],
        "job_id": case["job_id"],
        "http_status": status,
        "one_off_test_only": True,
        "state": state,
        "checkpoint": checkpoint,
    }
    reason = target.get("reason")
    if reason:
        result["reason"] = reason if reason in REASONS else "owner_review_required"
    if service == "statground" and test.get("runtime_probe_http") == 200:
        result["runtime_probe_http"] = 200
    if state == "test_verified":
        proof = (
            result.get("runtime_probe_http") == 200
            if service == "statground"
            else test.get("receipt_available") is True
        )
        if checkpoint != state or not proof or reason:
            result.update(state="reconcile_required", reason="verification_missing")
    return result


def update(row, state, reason=None):
    # Polling a saved result does not constitute a new observation.
    if (row["state"], row.get("reason")) == (state, reason) and row.get("observed_at"):
        return
    at = now()
    row["history"] = (row["history"] + [{"at": at, "state": state, "reason": reason}])[-16:]
    row.update(state=state, reason=reason, observed_at=at)


def timing(target, key):
    raw = target.get(key)
    if isinstance(raw, str) and len(raw) <= 40:
        try:
            value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if value.tzinfo:
                return value.astimezone(timezone.utc).isoformat()
        except ValueError:
            pass
    return None


def outcomes(row):
    state = row["state"]
    if state == "test_verified":
        return {"execution": "completed", "verification": "passed"}
    if row.get("reason") in {"verification_failed", "validation_failed"}:
        return {"execution": "completed", "verification": "failed"}
    return {"execution": state, "verification": "unconfirmed"}


def snapshot(entry, case, row):
    state = row["state"]
    proof = state == "test_verified"
    return dict(
        **entry,
        job_id=case["job_id"],
        **row,
        **outcomes(row),
        approval_state="pending" if row.get("reason") == "owner_selection_missing" else "registered",
        stages={
            "source": None,
            "loaded": None,
            "enriched": None,
            "translated": None,
            "approved": None,
            "cdn": None,
            "test_visible": None,
            "production_visible": None,
            "test_verified": proof,
        },
    )


class Gateway:
    def __init__(self, cases, store, owner):
        self.cases = cases
        self.jobs = registry(cases)
        self.journal = Journal(store)
        self.owner = owner

    async def request(self, service, submit, actor):
        case = self.cases[service]
        job_id = case["job_id"]
        entry = self.jobs[case["request"]["job_type"]]
        resource = entry["resource"]
        if submit:
            self.journal.record_actor(job_id, actor)
        try:
            with self.journal.guard(resource):
                return await self._request(service, submit, actor, job_id, resource)
        except Busy:
            existing = self.journal.get(job_id)
            if existing:
                return {
                    "service": service,
                    "job_id": job_id,
                    "state": existing["state"],
                    "checkpoint": existing["checkpoint"],
                    "one_off_test_only": True,
                    "environment": entry["environment"],
                    "submitted": submit,
                }
            return {"service": service, "state": "blocked", "reason": "resource_busy"}

    async def _request(self, service, submit, actor, job_id, resource):
        row = self.journal.get(job_id)
        previous = row.copy() if row else None
        if row is None:
            row = {
                "state": "unobserved",
                "checkpoint": "unobserved",
                "posts": 0,
                "adapter_sha256": ADAPTER_SHA256,
                "executor_revision": None,
                "history": [],
                "actors": [],
                "submitted_by": None,
                "started_at": None,
                "ended_at": None,
                "accepted_at": None,
            }
        if submit and not row["submitted_by"]:
            row["submitted_by"] = actor
        try:
            # A crash or lost response leaves intent durable. Reconcile via GET first.
            if not submit or row["posts"] or row.get("confirmed"):
                code, item = await self.owner(service, False)
            else:
                code, item = 404, None
            if submit and code == 404 and not row.get("confirmed") and row["posts"] < MAX_POSTS:
                row["posts"] += 1
                update(row, "accepted")
                self.journal.save(job_id, resource, row)
                code, item = await self.owner(service, True)
            if item is None:
                if code == 404 and not row["posts"] and not row.get("confirmed"):
                    return {"service": service, "state": "owner_request_failed", "http_status": code}
                raise ValueError("Owner unavailable")
            result = project(self.cases[service], item, code)
            target = item.get("test") or {}
            revision = target.get("executor_revision")
            if isinstance(revision, str) and re.fullmatch(r"[0-9a-f]{40}", revision):
                row["executor_revision"] = revision
            row["started_at"] = timing(target, "started_at") or row["started_at"]
            row["ended_at"] = timing(target, "ended_at") or row["ended_at"]
            row["verified_at"] = timing(target, "verified_at") if result["state"] == "test_verified" else None
            row["accepted_at"] = row["accepted_at"] or timing(item, "created_at")
            row["first_observed_at"] = row.get("first_observed_at") or now()
            row["confirmed"] = True
            row["checkpoint"] = result["checkpoint"]
            update(row, result["state"], result.get("reason"))
            row["last_result"] = result
        except (ValueError, KeyError, TypeError, AttributeError, OSError):
            # An uncertain response cannot authorize another operation or erase a receipt.
            if row["state"] != "test_verified":
                update(row, "reconcile_required", "owner_unavailable")
            result = {
                "service": service,
                "job_id": job_id,
                "state": "reconcile_required",
                "reason": "owner_unavailable",
                "environment": EXPECTED[service][0],
                "one_off_test_only": True,
            }
        if (row.get("confirmed") or row["posts"]) and (submit or row != previous):
            self.journal.save(job_id, resource, row)
        return {**result, "submitted": submit}
