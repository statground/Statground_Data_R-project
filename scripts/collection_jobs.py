"""Owner-pinned, one-slot collection checks on the existing TEST journal.

No client-selected mode, file, SQL, endpoint or command. No timer or automatic
replay. A worker consumes the queued ID outside the HTTP request.
"""

import re
import secrets
import time
import uuid
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from agent_jobs import Busy, now, operation_key

KST = timezone(timedelta(hours=9))
MODES = {
    "google_books.inbound": ("single", "enrich", "discover", "refresh"),
    "inflearn.refresh": ("collect", "translations", "readers"),
    "open_library.inbound": ("editions",),
}
TIMEOUT = {
    "google_books.inbound": 600,
    "inflearn.refresh": 6000,
    "open_library.inbound": 10800,
}
COUNTERS = frozenset(
    [
        "calls",
        "used_day",
        "remaining_day",
        "used_minute",
        "remaining_minute",
        "pending",
        "targets",
        "received",
        "loaded",
        "verified",
        "confirmed",
        "uncertain",
        "duplicates",
        "candidates",
        "changed",
        "no_match",
        "cached",
        "new",
        "price_changed",
        "missing",
        "stale",
        "restricted",
        "deleted",
        "rows",
        "editions",
        "matched_isbns",
        "last_seen_epoch",
        "translation_verified",
        "practice_verified",
        "public_verified",
        "key_configured",
        "enabled",
        "valid_isbn",
        "source_verified",
        "archive_verified",
        "readers_verified",
        "cursor",
        "invalid_isbn",
        "enriched",
    ]
)
REASONS = frozenset(
    [
        "processed",
        "no_target",
        "disabled",
        "key_missing",
        "invalid_isbn",
        "paused",
        "invalid_operation",
        "rights_required",
        "quota_denied",
        "run_limit",
        "minute_limit",
        "daily_limit",
        "transport_failed",
        "http_error",
        "rate_limited",
        "invalid_response",
        "response_limit",
        "existing_run",
        "disk_reserve",
        "archive_unverified",
        "checkpoint_mismatch",
        "reconcile_required",
        "verification_failed",
        "deadline",
        "ready_only",
    ]
)


@dataclass(frozen=True)
class Plan:
    mode: str
    slot: datetime
    revision: str
    source_digest: str
    principals: frozenset[str]
    window_minutes: int = 30

    def validate(self, kind):
        local = self.slot.astimezone(KST)
        slots = {
            "inflearn.refresh": ["09:05", "21:05"],
            "google_books.inbound": ["12:11"],
            "open_library.inbound": ["11:37"],
        }
        if (
            self.mode not in MODES[kind]
            or self.slot.utcoffset() is None
            or local.second
            or local.microsecond
            or local.strftime("%H:%M") not in slots[kind]
            or (kind == "open_library.inbound" and local.day != 8)
            or not re.fullmatch("[0-9a-f]{40}", self.revision)
            or not re.fullmatch("[0-9a-f]{64}", self.source_digest)
            or not self.principals
            or not 1 <= self.window_minutes <= 60
        ):
            raise ValueError("invalid collection plan")


def execution_id():
    return str(
        uuid.UUID(
            int=((time.time_ns() // 1000000) << 80)
            | (7 << 76)
            | (secrets.randbits(12) << 64)
            | (2 << 62)
            | secrets.randbits(62)
        )
    )


def counters(values):
    return {
        name: int(value)
        for name, value in values.items()
        if name in COUNTERS and type(value) in (int, bool) and 0 <= value < 2**63
    }


def validated(kind, mode, result):
    if kind == "google_books.inbound":
        n = result.get("received", 0)
        if not n or n > result.get("calls", 0):
            return False
        if mode == "single":
            return n == result["calls"] == 1
        return n == result.get("loaded") == result.get("verified") and result.get("pending") == 0
    if kind == "open_library.inbound":
        return (
            result.get("rows", 0) > 0
            and result.get("archive_verified") is True
            and result.get("verified") == 1
        )
    if mode == "readers":
        return result.get("readers_verified") is True
    if mode == "translations":
        return result.get("translation_verified") is True
    return all(
        result.get(k) is True
        for k in ("source_verified", "practice_verified", "translation_verified", "public_verified")
    )


class Collections:
    def __init__(self, journal, plans=None, clock=None, readiness=None):
        self.journal = journal
        self.plans = dict(plans or {})
        self.readiness = {}
        if readiness is not None:
            observed = datetime.fromisoformat(readiness["observed_at"])
            if observed.utcoffset() is None or observed > datetime.now(KST):
                raise ValueError("invalid observation")
            self.readiness = {
                "inventory_at": observed.isoformat(),
                "inventory": counters(readiness["metrics"]),
            }
        self.clock = clock or (lambda: datetime.now(KST))
        for kind, plan in self.plans.items():
            plan.validate(kind)

    def describe(self, kind, actor):
        plan = self.plans.get(kind)
        meta = {"modes": list(MODES[kind]), "timeout_seconds": TIMEOUT[kind]}
        if not plan or actor not in plan.principals:
            return meta
        slot = plan.slot.astimezone(KST)
        delta = (self.clock() - slot).total_seconds()
        window = "early" if delta < 0 else "missed" if delta >= 60 * plan.window_minutes else "open"
        return {
            **meta,
            "mode": plan.mode,
            "scheduled_at": slot.isoformat(),
            "revision": plan.revision,
            "window": window,
            "enabled": window == "open",
            "permission": "submit",
            "scope": "isolated_one_off",
        }

    def latest(self, kind):
        with closing(self.journal.store.connect()) as db:
            key = db.execute(
                "SELECT job_id FROM mcp_projection WHERE resource=? ORDER BY rowid DESC LIMIT 1",
                ("collection:" + kind,),
            ).fetchone()
        return self.read(key[0], True) if key else None

    def read(self, job_id, evidence=False):
        row = self.journal.get(job_id)
        if not row or row.get("collection") not in MODES:
            return None
        out = {
            k: row[k]
            for k in (
                "job_id",
                "state",
                "checkpoint",
                "observed_at",
                "job_type",
                "execution_id",
                "scheduled_at",
                "revision",
                "source_digest",
                "mode",
                "reason",
                "started_at",
                "ended_at",
            )
            if k in row
        }
        if evidence:
            out.update(
                metrics=row.get("metrics", {}),
                verification=row.get("verification", "unconfirmed"),
                execution=row["state"],
            )
        return dict(out, service="statground", environment="testgo", one_off_test_only=True)

    def submit(self, kind, actor):
        info = self.describe(kind, actor)
        if not info.get("enabled"):
            return {"state": "blocked", "reason": info.get("window", "paused")}
        plan = self.plans[kind]
        key = operation_key(
            kind,
            plan.mode,
            info["scheduled_at"],
            plan.source_digest,
            "testgo",
            plan.revision,
        )
        resource = "collection:" + kind
        try:
            with self.journal.guard(resource):
                if not self.journal.get(key):
                    # A plan change cannot spend the same slot again.
                    with closing(self.journal.store.connect()) as db:
                        if db.execute(
                            """SELECT 1 FROM mcp_projection WHERE resource=? AND
                            json_extract(projection,'$.scheduled_at')=?""",
                            (resource, info["scheduled_at"]),
                        ).fetchone():
                            return {"state": "blocked", "reason": "slot_used"}
                    row = {
                        "collection": kind,
                        "job_type": kind,
                        "job_id": key,
                        "execution_id": execution_id(),
                        "state": "queued",
                        "checkpoint": "accepted",
                        "mode": plan.mode,
                        "revision": plan.revision,
                        "source_digest": plan.source_digest,
                        "observed_at": now(),
                        "scheduled_at": info["scheduled_at"],
                    }
                    self.journal.record_actor(key, actor)
                    self.journal.save(key, resource, row)
                else:
                    self.journal.record_actor(key, actor)
                return self.read(key)
        except Busy:
            if self.journal.get(key):
                self.journal.record_actor(key, actor)
            return self.read(key) or {"state": "blocked", "reason": "resource_busy"}

    def consume(self, job_id, worker):
        """Local trusted worker only. An interrupted execution requires reconciliation."""
        row = self.journal.get(job_id)
        if not row or row.get("collection") not in self.plans:
            raise ValueError("paused")
        kind = row["collection"]
        plan = self.plans[kind]
        resource = "collection:" + kind
        with self.journal.guard(resource):
            row = self.journal.get(job_id)
            if row["state"] == "running":
                # We hold the exclusive lock. A previous consumer stopped in flight.
                row.update(
                    state="reconcile_required",
                    reason="reconcile_required",
                    verification="unconfirmed",
                    observed_at=now(),
                )
                self.journal.save(job_id, resource, row)
            if row["state"] != "queued":
                return self.read(job_id, True)
            expected = operation_key(
                kind,
                plan.mode,
                plan.slot.astimezone(KST).isoformat(),
                plan.source_digest,
                "testgo",
                plan.revision,
            )
            if job_id != expected or not plan.principals.intersection(row["actors"]):
                raise ValueError("not_admitted")
            if not (plan.slot <= self.clock() < plan.slot + timedelta(minutes=plan.window_minutes)):
                row.update(
                    state="failed",
                    reason="missed",
                    observed_at=now(),
                    ended_at=now(),
                    verification="unconfirmed",
                )
                self.journal.save(job_id, resource, row)
                return self.read(job_id, True)

            def save(stage, values):
                if stage not in (
                    "started",
                    "selected",
                    "received",
                    "normalized",
                    "loaded",
                    "checked",
                ):
                    raise ValueError("unknown_stage")
                row.update(checkpoint=stage, observed_at=now(), metrics=counters(values))
                self.journal.save(job_id, resource, row)

            row.update(state="running", started_at=now())
            save("started", {})
            start = time.monotonic()
            try:
                result = worker(plan, row["execution_id"], save, TIMEOUT[kind])
                reason = result["reason"]
                if reason not in REASONS:
                    raise ValueError("unrecognized verdict")
                if time.monotonic() - start > TIMEOUT[kind]:
                    reason = "deadline"
                ok = reason == "processed" and validated(kind, plan.mode, result)
                if not ok and reason == "processed":
                    reason = "verification_failed"
                uncertain = reason in ("deadline", "reconcile_required")
                row.update(
                    reason=reason,
                    state="reconcile_required" if uncertain else "test_verified" if ok else "failed",
                    verification="unconfirmed" if uncertain else "passed" if ok else "failed",
                )
                save("checked", result)
            except Exception:  # noqa: BLE001 - never relay a provider error or token
                row.update(
                    state="reconcile_required",
                    reason="reconcile_required",
                    verification="unconfirmed",
                )
            row.update(ended_at=now(), observed_at=now())
            self.journal.save(job_id, resource, row)
            return self.read(job_id, True)
