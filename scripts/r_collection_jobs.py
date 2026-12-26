"""Paused 06–10 owner. Private fixture journal only, no timer, network or live sink."""

import argparse
import json
import os
import re
import sqlite3
import stat
import subprocess
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from agent_jobs import Busy, now, operation_key
from collection_jobs import KST, execution_id
from owned_publication import canonical
from r_collection_records import (
    AVAILABILITY,
    COMMUNITY,
    DIGEST,
    PACKAGE,
    SOCIAL,
    derive,
    digest,
    normalize,
    require,
    stamp,
)

YOUTUBE_OWNER = "r-project-youtube-ingest"
PACKAGE_STEPS = (
    "cran-metadata,cran-downloads,cran-checks",
    "cran-archive",
    "cran-task-views",
    "r-core-news,package-news",
    *(f"cran-reverse-dependencies:{shard}/4" for shard in range(4)),
    "cran-package-pages,bioconductor,bioconductor-package-pages,runiverse,runiverse-package-pages",
    "cran-website-discovery,r-websites,github-repos,osv-security,bibliometric-mentions",
)


@dataclass(frozen=True)
class Job:
    number: str
    slot: str
    scope: str
    resource: str
    steps: tuple[str, ...]
    worker_seconds: int = 10800


JOBS = {
    PACKAGE: Job("06", "00:51", "package", "r-project-package-pipeline", PACKAGE_STEPS),
    SOCIAL: Job("07", "05:31", "social", YOUTUBE_OWNER, ("youtube", "rblogger-pipeline", "mastodon")),
    COMMUNITY: Job(
        "08",
        "12:51",
        "community",
        "r-project-collect-community-default-0",
        ("collect_r_sources", "validate_r_community_collection", "community", "wait:source"),
    ),
    DIGEST: Job(
        "09",
        "16:51",
        "community-digest",
        "r-project-collect-community-digest-default-0",
        ("community-digest", "wait:digest"),
    ),
    AVAILABILITY: Job("10", "*:17", "youtube-availability", YOUTUBE_OWNER, ("backfill-metadata",)),
}
LIMIT = 4 << 20
SHA = re.compile("[0-9a-f]{64}")


@dataclass(frozen=True)
class Plan:
    job_type: str
    slot: datetime
    revision: str
    source_digest: str
    principals: frozenset[str]

    def __post_init__(self):
        require(self.job_type in JOBS and self.slot.utcoffset() is not None)
        t = self.slot.astimezone(KST)
        require(
            not t.second
            and not t.microsecond
            and JOBS[self.job_type].slot in (t.strftime("%H:%M"), t.strftime("*:%M"))
        )
        require(re.fullmatch("[0-9a-f]{40}", self.revision) and SHA.fullmatch(self.source_digest))
        require(
            isinstance(self.principals, frozenset)
            and self.principals
            and all(re.fullmatch("[a-z][a-z0-9_.-]{0,47}", name) for name in self.principals)
        )

    @property
    def scheduled(self):
        return self.slot.astimezone(KST).isoformat()

    @property
    def key(self):
        return operation_key(
            self.job_type, "fixture", self.scheduled, JOBS[self.job_type].scope, "isolated", self.revision
        )


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs))
    return result


def decode(payload):
    obj = json.loads(payload, object_pairs_hook=unique)
    require(isinstance(obj, dict))
    canonical(obj)  # Reject non-finite numbers before persisting any projection.
    return obj


def describe(kind):
    job = JOBS[kind]
    return {
        "enabled": False,
        "can_submit": False,
        "schedule": "paused",
        "environment": "isolated",
        "mode": "fixture",
        "timeout_seconds": job.worker_seconds,
    }


class Owner:
    """One SQLite file is one isolated authority. It cannot fence a shared sink."""

    def __init__(self, directory, binary, clock=lambda: datetime.now(KST)):
        p = Path(directory)
        p.mkdir(mode=0o700, parents=True, exist_ok=True)
        st = p.lstat()
        require(stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid() and not st.st_mode & 0o077)
        self.path = p / "r-collection-fixtures.sqlite3"
        require(not self.path.is_symlink())
        self.binary = Path(binary).resolve(strict=True)
        self.clock = clock
        with self.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS runs(
                    id TEXT PRIMARY KEY, resource TEXT, slot TEXT, kind TEXT, epoch INTEGER,
                    active INTEGER, info BLOB, capture BLOB, intent BLOB, UNIQUE(kind,slot));
                CREATE UNIQUE INDEX IF NOT EXISTS fixture_owner ON runs(resource) WHERE active=1;
                CREATE TABLE IF NOT EXISTS actors(id TEXT,actor TEXT,PRIMARY KEY(id,actor));
                CREATE TABLE IF NOT EXISTS delivery(
                    id TEXT PRIMARY KEY,epoch INTEGER,batch TEXT,ack TEXT,outbox TEXT,body BLOB);
                CREATE TABLE IF NOT EXISTS current_item(
                    entity TEXT PRIMARY KEY,slot TEXT,run_id TEXT,body BLOB);
            """)

    @contextmanager
    def db(self):
        db = sqlite3.connect(self.path, timeout=3)
        try:
            with db:
                db.execute("BEGIN IMMEDIATE")
                yield db
        finally:
            db.close()

    def _claim(self, plan, actor, payload):
        job = JOBS[plan.job_type]
        require(actor in plan.principals and isinstance(payload, bytes) and len(payload) <= LIMIT)
        with self.db() as db:
            old = db.execute("SELECT info FROM runs WHERE id=?", (plan.key,)).fetchone()
            if old:
                info = decode(old[0])
                require(info["source_digest"] == plan.source_digest == digest(payload))
                db.execute("INSERT OR IGNORE INTO actors VALUES (?,?)", (plan.key, actor))
                return info, False
            require(0 <= (self.clock() - plan.slot).total_seconds() < 1800)
            epoch, active, latest = db.execute(
                "SELECT COALESCE(MAX(epoch),0),MAX(active),MAX(slot) FROM runs WHERE resource=?",
                (job.resource,),
            ).fetchone()
            if active:
                raise Busy
            require(not latest or plan.scheduled > latest)
            info = {
                "schema": "sg.r.collection.receipt.v1",
                "job_id": plan.key,
                "job_type": plan.job_type,
                "workflow": job.number,
                "execution_id": execution_id(),
                "receipt_id": execution_id(),
                "revision": plan.revision,
                "scope": job.scope,
                "resource": job.resource,
                "planned_steps": list(job.steps),
                "worker_timeout_seconds": job.worker_seconds,
                "capture_id": execution_id(),
                "captured_at": now(),
                "source_observed_at": None,
                "verified_at": None,
                "authority": "local_fixture_only",
                "layer": "Inbound",
                "source_revision": None,
                "promotion": "fixture_only",
                "owner_generation": None,
                "visibility_revision": None,
                "cdn_pin": None,
                "served_generation": None,
                "result_hash": None,
                "outbox": "not_attempted",
                "cdn_candidate": "blocked",
                "seo": "ineligible",
                "scheduled_at": plan.scheduled,
                "mode": "fixture",
                "environment": "isolated",
                "source_digest": plan.source_digest,
                "epoch": epoch + 1,
                "state": "running",
                "observed_at": now(),
                "checkpoint": None,
                "watermark": None,
                "received": True,
                "integrity": False,
                "normalized": False,
                "load": "not_attempted",
                "verified": False,
                "aggregate": "blocked",
                "read_model": "absent",
                "generation": None,
                "public_url": None,
                "publication": "blocked",
                "eligible_for_7d": False,
                "eligible_for_19": False,
            }
            db.execute(
                "INSERT INTO runs VALUES(?,?,?,?,?,1,?,?,NULL)",
                (plan.key, job.resource, plan.scheduled, plan.job_type, epoch + 1, canonical(info), payload),
            )
            db.execute("INSERT INTO actors VALUES(?,?)", (plan.key, actor))
            return info, True

    def _save(self, db, info, active):
        info["observed_at"] = now()
        changed = db.execute(
            "UPDATE runs SET info=?,active=? WHERE id=? AND epoch=? AND active=1",
            (canonical(info), active, info["job_id"], info["epoch"]),
        ).rowcount
        require(changed == 1)
        return info

    @staticmethod
    def _previous(db, entity):
        row = db.execute("SELECT body FROM current_item WHERE entity=?", (entity,)).fetchone()
        return decode(row[0]) if row else None

    @staticmethod
    def _parents(db, parent_ids, observed):
        require(
            isinstance(parent_ids, list)
            and 0 < len(parent_ids) <= 8
            and len(set(parent_ids)) == len(parent_ids)
        )
        parents, watermarks = [], []
        for key in parent_ids:
            require(SHA.fullmatch(key))
            row = db.execute(
                """SELECT info,intent,body,capture,batch FROM runs JOIN delivery USING(id)
                       WHERE id=? AND active=0 AND kind=? AND runs.epoch=delivery.epoch
                       AND ack='accepted' AND outbox='clear'""",
                (key, COMMUNITY),
            ).fetchone()
            require(row)
            info = decode(row[0])
            collected = stamp(info["source_observed_at"])
            require(
                info["verified"]
                and collected <= observed
                and digest(row[3]) == info["source_digest"]
                and row[4] == info["batch_id"]
                and row[1] == row[2]
                and digest(row[2]) == info["result_hash"]
            )
            watermarks.append(stamp(info["watermark"]))
            for item in decode(row[2])["items"]:
                current = db.execute(
                    "SELECT run_id,body FROM current_item WHERE entity=?", (item["entity"],)
                ).fetchone()
                if current and current[0] == key:
                    require(current[1] == canonical(item))
                    parents.append((item, collected))
                    require(len(parents) <= 1000)
        return parents, min(watermarks)

    def _prepare(self, db, info):
        blob = db.execute("SELECT capture FROM runs WHERE id=?", (info["job_id"],)).fetchone()[0]
        require(digest(blob) == info["source_digest"])
        info["integrity"] = True
        envelope = decode(blob)
        kind = info["job_type"]
        field = "parents" if kind == DIGEST else "items"
        require(
            set(envelope)
            == {
                "schema",
                "job_type",
                "observed_at",
                "source_watermark",
                "checkpoint",
                "rights",
                "provider_ok",
                field,
            }
        )
        require(
            envelope["schema"] == "sg.r.fixture.v1"
            and envelope["rights"] == "fixture_metadata_only"
            and envelope["job_type"] == kind
            and envelope["provider_ok"] is True
        )
        info["layer"] = "L0"
        observed = stamp(envelope["observed_at"])
        require(stamp(info["scheduled_at"]) <= observed <= self.clock())
        watermark = stamp(envelope["source_watermark"])
        require(watermark <= observed)
        info["source_observed_at"] = observed.isoformat()
        require(SHA.fullmatch(envelope["checkpoint"]) and isinstance(envelope[field], list))

        def previous(entity):
            return self._previous(db, entity)

        if kind == DIGEST:
            parents, floor = self._parents(db, envelope[field], observed)
            watermark = min(watermark, floor)
            items, counts = derive(self.binary, parents, observed, now(), previous)
            info["parents"] = envelope[field]
        else:
            items, counts = normalize(self.binary, kind, envelope[field], observed, previous)
        info.update(
            normalized=True,
            metrics={**counts, "rows": len(items)},
            watermark=watermark.isoformat(),
            checkpoint=envelope["checkpoint"],
        )
        if not items:
            info["state"] = "no_candidates"
            return None
        for item in items:
            item["event_id"] = execution_id()
        info["targets"] = sorted({item["target"] for item in items})
        info["lineage_hash"] = digest(
            [[item["entity"], item["event_id"], item["source_revision"]] for item in items]
        )
        info.update(batch_id=execution_id(), source_revision=digest([i["source_revision"] for i in items]))
        intent = canonical(
            {
                k: info[k]
                for k in (
                    "job_id",
                    "execution_id",
                    "capture_id",
                    "revision",
                    "scope",
                    "source_digest",
                    "source_revision",
                    "checkpoint",
                    "batch_id",
                    "epoch",
                    "watermark",
                )
            }
            | {"items": items}
        )
        require(len(intent) <= 8 << 20)
        info.update(result_hash=digest(intent), load="intent")
        db.execute("UPDATE runs SET intent=? WHERE id=?", (intent, info["job_id"]))
        return intent

    def _deliver(self, info, intent):
        # Simulated sink. Check the epoch at the write itself and persist ACK with the exact batch.
        with self.db() as db:
            n = db.execute(
                """INSERT INTO delivery
                SELECT id,epoch,?,'accepted','clear',intent FROM runs
                WHERE id=? AND epoch=? AND active=1 AND intent=?""",
                (info["batch_id"], info["job_id"], info["epoch"], intent),
            ).rowcount
            require(n == 1)

    def run(self, plan: Plan, actor: str, payload: bytes):
        info, fresh = self._claim(plan, actor, payload)
        if not fresh:
            return info
        with self.db() as db:
            try:
                intent = self._prepare(db, info)
            except (
                ValueError,
                KeyError,
                TypeError,
                AttributeError,
                OverflowError,
                OSError,
                UnicodeError,
                RecursionError,
                subprocess.SubprocessError,
            ):
                info.update(state="failed", reason="input_rejected", normalized=False)
                return self._save(db, info, False)
            self._save(db, info, intent is not None)
        if intent is None:
            return info
        try:
            self._deliver(info, intent)
        except (OSError, sqlite3.Error, ValueError):
            # A missing response can mean committed. Never call the writer twice.
            pass
        return self.reconcile(plan)

    def reconcile(self, plan: Plan):
        """Owner-only recovery. Inspect the exact stored intent, ACK, outbox and bytes. No writer calls."""
        with self.db() as db:
            row = db.execute(
                """SELECT info,active,capture,intent FROM runs WHERE id=?""", (plan.key,)
            ).fetchone()
            require(row)
            encoded, active, capture, intent = row
            info = decode(encoded)
            require(plan.source_digest == info["source_digest"])
            if not active:
                return info
            if intent is None:
                # The initial receipt committed, but no write intent was ever sealed.
                info.update(state="failed", reason="interrupted_before_intent")
                return self._save(db, info, False)
            delivery = db.execute(
                "SELECT epoch,batch,ack,outbox,body FROM delivery WHERE id=?", (plan.key,)
            ).fetchone()
            info.update(state="reconcile_required", load="unknown", outbox="unknown")
            if not delivery or digest(capture) != plan.source_digest or digest(intent) != info["result_hash"]:
                return self._save(db, info, True)
            batch = decode(intent)
            if delivery[:2] != (info["epoch"], info["batch_id"]) or any(
                v != info.get(k) for k, v in batch.items() if k != "items"
            ):
                return self._save(db, info, True)
            _, _, ack, outbox, body = delivery
            info["outbox"] = "clear" if outbox == "clear" else "unconfirmed"
            if ack == "rejected" and outbox == "clear" and body is None:
                info.update(state="failed", load="rejected")
                return self._save(db, info, False)
            if ack != "accepted" or outbox != "clear":
                return self._save(db, info, True)
            info["load"] = "acknowledged"
            if body != intent:
                info["reason"] = "readback_mismatch"
                return self._save(db, info, True)
            if plan.job_type == DIGEST:
                try:
                    parents, _ = self._parents(db, info["parents"], stamp(info["source_observed_at"]))
                except ValueError:
                    info["reason"] = "parent_unconfirmed"
                    return self._save(db, info, True)
                current = {(r["entity"], r["source_revision"]) for r, _ in parents}
                if any(
                    (s["entity"], s["source_revision"]) not in current
                    for g in batch["items"]
                    for s in g["sources"]
                ):
                    info.update(state="failed", reason="stale_parent")
                    return self._save(db, info, False)
            for item in batch["items"]:
                keys = ["entity"]
                if "version_id" in item:
                    current = self._previous(db, item["entity"])
                    # An edit to a known older release cannot roll back the current pointer.
                    if (
                        current
                        and current["version_id"] != item["version_id"]
                        and self._previous(db, item["version_id"])
                    ):
                        keys.clear()
                    keys.append("version_id")
                for key in keys:
                    db.execute(
                        "INSERT OR REPLACE INTO current_item VALUES(?,?,?,?)",
                        (item[key], plan.scheduled, plan.key, canonical(item)),
                    )
            info["layer"] = "L2_digest_plan" if plan.job_type == DIGEST else "L1"
            info.pop("reason", None)
            info.update(
                state="fixture_verified",
                verified=True,
                verified_at=now(),
                verified_checkpoint=info["checkpoint"],
            )
            return self._save(db, info, False)

    def read(self, job_id, evidence=False):
        return StoredEvidence(self.path).read(job_id, evidence)


class StoredEvidence:
    """Read-only projection injected by a future owner, independent of the worker."""

    jobs = frozenset(JOBS)
    describe = staticmethod(describe)

    def __init__(self, path):
        self.path = Path(path).resolve(strict=True)

    def read(self, job_id, evidence=False):
        """Stored MCP projection. No source payloads, actors or collector calls."""
        if not SHA.fullmatch(job_id):
            return None
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            row = db.execute("SELECT info FROM runs WHERE id=?", (job_id,)).fetchone()
        if not row:
            return None
        info = decode(row[0])
        require(
            info["job_type"] in JOBS
            and info["job_id"] == job_id
            and info["environment"] == "isolated"
            and info["mode"] == "fixture"
        )
        keys = ("job_type", "job_id", "state", "mode", "execution_id", "observed_at", "reason")
        result = {"service": "webr", **{k: info[k] for k in keys if k in info}}
        if evidence:
            result.update(
                revision=info["revision"],
                source_digest=info["source_digest"],
                checkpoint=info["layer"],
                metrics={
                    **info.get("metrics", {}),
                    "received": int(info["received"]),
                    "integrity": int(info["integrity"]),
                    "normalized": int(info["normalized"]),
                    "loaded": int(info["load"] == "acknowledged"),
                    "verified": int(info["verified"]),
                    "published": 0,
                },
                execution="isolated",
                verification="passed" if info["verified"] else "unconfirmed",
            )
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True)
    parser.add_argument("--collector", required=True)
    parser.add_argument("--plan", required=True, type=Path)
    parser.add_argument("--actor", required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--fixture", type=Path)
    mode.add_argument("--reconcile", action="store_true")
    args = parser.parse_args()
    data = decode(args.plan.read_bytes())
    data.update(slot=stamp(data["slot"]), principals=frozenset(data["principals"]))
    plan = Plan(**data)
    require(args.actor in plan.principals)
    owner = Owner(args.directory, args.collector)
    if args.reconcile:
        info = owner.reconcile(plan)
    else:
        with args.fixture.open("rb") as source:
            info = owner.run(plan, args.actor, source.read(LIMIT + 1))
    print(json.dumps(info, sort_keys=True))
    return 0 if info["state"] in ("fixture_verified", "no_candidates") else 2


if __name__ == "__main__":
    raise SystemExit(main())
