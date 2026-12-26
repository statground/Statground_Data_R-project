"""Single-owner Statground publication. No listener, scheduler, credentials or default target."""

import argparse
import fcntl
import os
import sqlite3
import sys
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile

from editorial_evidence import Invalid, instant, require
from owned_publication import (
    HEX,
    Blocked,
    canonical,
    digest,
    matches,
    private_path,
    strict_json,
)
from statground_release_input import (
    Authority,
    approved,
    identity,
    journal,
    now,
    projected,
)

ROOT = "0" * 64
HIDE = ("private", "withdraw", "archive")
MAX_MODEL = 4 << 20
MAX_ITEMS = 128


def save(path, body, *, replace=False):
    """Publish one fully synced file on the same filesystem, under the writer lock."""
    if not replace and path.exists():
        require(path.read_bytes() == body, "immutable_conflict")
        return
    with NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(body)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, path)
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def exclusive(path):
    with path.open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def hashed(path, expected):
    data = path.read_bytes()
    require(digest(data) == expected, "digest_mismatch")
    return strict_json(data)


def check_gates(gates, selection, at):
    # The curator signs the exact hashes in plan.intent, including the authority
    # snapshot and L0 restore, L1 validation and L2 completeness receipts.
    fields = {
        "restore",
        "validation",
        "completeness",
        "redistribution",
        "tidb_authority",
    }
    require(
        isinstance(gates, dict)
        and set(gates) == fields | {"selection", "valid_until"}
        and gates["selection"] == selection
        and instant(gates["valid_until"]) > max(now(), instant(at))
        and all(matches(HEX, gates[k]) and gates[k] != ROOT for k in fields)
        and len({gates[k] for k in fields}) == len(fields),
        "missing_promotion_proof",
    )


def gate_receipts(root, gates, selection, at):
    check_gates(gates, selection, at)
    for name in sorted(gates.keys() - {"valid_until", "selection"}):
        path = private_path(root / ("proof-" + gates[name]))
        require(path.stat().st_size <= 8192, "proof_size")
        row = hashed(path, gates[name])
        require(
            set(row)
            == {
                "check",
                "environment",
                "selection",
                "observed_at",
                "valid_until",
                "receipt_sha256",
                "passed",
            }
            and row["check"] == name
            and row["environment"] == "production"
            and row["passed"] is True
            and row["selection"] == selection
            and matches(HEX, row["receipt_sha256"])
            and row["receipt_sha256"] != ROOT
            and instant(row["observed_at"]) <= now()
            and instant(row["valid_until"]) >= instant(gates["valid_until"]),
            "invalid_promotion_proof",
        )
        if name == "tidb_authority":
            require(
                (now() - instant(row["observed_at"])).total_seconds() <= 900,
                "stale_authority",
            )


class Publisher:
    def __init__(self, owner, root, authority):
        self.owner = owner
        self.root = private_path(root, directory=True)
        self.auth = authority
        self.env = authority.environment
        self.reader = root / "reader"
        self.reader.mkdir(mode=0o700, exist_ok=True)
        self.pointer = self.reader / "current"
        self.pending = root / "pending"
        self.lock = root / "writer.lock"
        self.drain = self.reader / "admission.lock"
        with exclusive(self.lock):
            if not (root / "environment").exists():
                save(self.pointer, ROOT.encode())
            save(root / "environment", self.env.encode())
            self.drain.touch(mode=0o600, exist_ok=True)

    def current(self):
        value = self.pointer.read_text()
        require(matches(HEX, value), "bad_pointer")
        return value

    def plan(self, generation):
        require(matches(HEX, generation) and generation != ROOT, "bad_generation")
        model = hashed(self.root / (generation + ".preview"), generation)
        plan = hashed(self.root / (generation + ".plan"), model["intent"])
        require(
            model["environment"] == self.env and plan["environment"] == self.env,
            "environment",
        )
        return plan, model

    def history(self, generation):
        if generation == ROOT:
            return {}, {}
        plan, model = self.plan(generation)
        return plan["inventory"], model["items"]

    def candidate(
        self,
        action,
        parent,
        at,
        *,
        job_id=None,
        receipts=None,
        content_id=None,
        restore=None,
        gates=None,
    ):
        """Return a challenge to an independent curator. No write to the reader namespace."""
        require(parent == self.current(), "generation_conflict")
        require(action in ("create", "edit", "rollback", *HIDE), "invalid_action")
        inventory, items = self.history(parent)
        require(instant(at).isoformat() == at, "utc_schedule_required")
        if parent != ROOT:
            require(
                instant(at) >= instant(self.plan(parent)[0]["at"]), "clock_regression"
            )
        evidence = None
        actors = []
        if action in HIDE:
            cid = identity(content_id)
            require(not any((job_id, receipts, restore, gates)), "unexpected_evidence")
            old = inventory.get(cid)
            require(
                old and old["state"] != "archive" and old["state"] != action,
                "unknown_or_closed",
            )
            actors = old["actors"]
            record = dict(old, state=action)
            items.pop(cid, None)
        else:
            if action == "rollback":
                previous, _ = self.plan(restore)
                require(
                    (self.root / (restore + ".verified")).exists()
                    and previous["evidence"],
                    "unverified_restore",
                )
                job_id = previous["evidence"]["job_id"]
                receipts = previous["evidence"]["receipts"]
            with journal(self.owner) as db:
                job, draft, catalog, participants = approved(
                    db, self.auth, job_id, receipts, current=action != "rollback"
                )
            if self.env == "production":
                # Sealed independent source owner attestations (outside the manuscript).
                gate_receipts(self.root, gates, job["request"]["sha256"], at)
            else:
                require(gates is None, "simulation_evidence")
            actors = sorted(participants)
            summary = job["receipt"]["summary"]
            cid = summary["content_id"]
            old = inventory.get(cid)
            require(
                not any(
                    k != cid and v["key"] == draft.key for k, v in inventory.items()
                ),
                "duplicate_key",
            )
            require(
                not old or (old["state"] != "archive" and old["key"] == draft.key),
                "closed_or_moved",
            )
            if action == "rollback":
                require(
                    old
                    and old["state"] == "public"
                    and previous["content_id"] == cid
                    and old["visible"] != summary["revision"]
                    and old["epoch"] == previous["inventory"][cid]["epoch"],
                    "unsafe_rollback",
                )
            elif action == "create":
                require(not old and not draft.parent, "not_new")
            else:
                require(old and old["latest"] == draft.parent, "revision_conflict")
            require(instant(receipts[-1]["observed_at"]) <= instant(at), "schedule")
            article = projected(job, draft, catalog, receipts[0]["observed_at"], at)
            if old:
                article["published"] = old["published"]
            article["updated"] = at
            require(
                not any(
                    other["kind"] == article["kind"]
                    and any(
                        lang in other["copies"]
                        and copy["title"].strip().casefold()
                        == other["copies"][lang]["title"].strip().casefold()
                        for lang, copy in article["copies"].items()
                    )
                    for key, other in items.items()
                    if key != cid
                ),
                "duplicate_title",
            )
            items[cid] = article
            record = {
                "state": "public",
                "actors": actors,
                "key": draft.key,
                "published": article["published"],
                "latest": old["latest"]
                if action == "rollback"
                else article["revision"],
                "visible": article["revision"],
                "epoch": old["epoch"] if old else 0,
            }
            # Capture only the selected, validated source and detached decisions in private custody.
            evidence = {
                "job_id": job_id,
                "receipts": receipts,
                "request": job["request"],
                "summary": summary,
                "package": job["receipt"]["package"],
                "author": job["receipt"]["submitted_by"],
            }
        if action in HIDE:
            record["epoch"] += 1
        inventory[cid] = record
        require(len(inventory) <= MAX_ITEMS, "capacity")
        plan = {
            "environment": self.env,
            "action": action,
            "parent": parent,
            "content_id": cid,
            "at": at,
            "restore": restore,
            "inventory": inventory,
            "evidence": evidence,
            "actors": actors,
            "transform": "statground.editorial.v1",
            "gates": gates,
        }
        # Materialize locale membership once per sealed generation. No cross-domain
        # joins or latest-version discovery by the web request.
        index = {}
        for key, row in sorted(
            items.items(), key=lambda pair: (pair[1]["updated"], pair[0]), reverse=True
        ):
            for locale in row["copies"]:
                index.setdefault(locale, []).append(key)
        model = {
            "schema": "statground.editorial.v1",
            "index": index,
            "environment": self.env,
            "intent": digest(canonical(plan)),
            "items": items,
        }
        payload = canonical(model)
        require(len(payload) <= MAX_MODEL, "capacity")
        gen = digest(payload)
        with exclusive(self.lock):
            require(
                parent == self.current() and not self.pending.exists(),
                "generation_conflict",
            )
            save(self.root / (gen + ".plan"), canonical(plan))
            save(self.root / (gen + ".preview"), payload)
            self.plan(gen)
        return {
            "generation": gen,
            "environment": self.env,
            "parent": parent,
            "action": action,
            "content_id": cid,
            "revision": record["visible"],
            "scheduled": at,
            "intent": model["intent"],
        }

    def preview(self, generation):
        from statground_preview import preview_generation

        report = preview_generation(self, generation)
        with exclusive(self.lock):
            path = self.root / (generation + ".preview-proof")
            if not path.exists():
                save(path, canonical(report))
            else:
                recorded = strict_json(path.read_bytes())
                require(
                    recorded["generation"] == generation
                    and recorded["environment"] == self.env,
                    "preview_environment",
                )
        return {**strict_json(path.read_bytes()), "proof": digest(path.read_bytes())}

    def activate(self, generation, decisions):
        with exclusive(self.lock):
            plan, model = self.plan(generation)
            if (self.root / (generation + ".verified")).exists():
                return self.status(generation)
            require(not self.pending.exists(), "reconcile_first")
            require(
                not (self.root / (generation + ".attempt")).exists(), "spent_attempt"
            )
            require(self.current() == plan["parent"], "generation_conflict")
            hide = plan["action"] in HIDE
            roles = ("withdraw",) if hide else ("curator", "preview", "release")
            require(set(decisions) == set(roles), "missing_decision")
            last = (
                instant("1970-01-01T00:00:00Z")
                if hide
                else instant(plan["evidence"]["receipts"][-1]["observed_at"])
            )
            for role in roles:
                subject = generation
                if role == "preview" and self.env == "production":
                    proof = (self.root / (generation + ".preview-proof")).read_bytes()
                    report = strict_json(proof)
                    require(
                        report["generation"] == generation
                        and report["environment"] == self.env,
                        "preview_environment",
                    )
                    subject = [generation, digest(proof)]
                    last = max(last, instant(report["observed_at"]))
                last = self.auth.verify(
                    role, subject, decisions[role], last, plan["actors"]
                )
            require(
                0 <= (now() - instant(plan["at"])).total_seconds() <= 900
                and (now() - last).total_seconds() <= 900,
                "schedule_or_expiry",
            )
            if not hide:
                if self.env == "production":
                    gate_receipts(
                        self.root,
                        plan["gates"],
                        plan["evidence"]["request"]["sha256"],
                        plan["at"],
                    )
                with journal(self.owner) as db:
                    source = plan["evidence"]
                    job, _, _, _ = approved(
                        db,
                        self.auth,
                        source["job_id"],
                        source["receipts"],
                        current=plan["action"] != "rollback",
                    )
                    require(
                        job["receipt"]["package"] == source["package"]
                        and job["receipt"]["summary"]["revision"]
                        == plan["inventory"][plan["content_id"]]["visible"],
                        "input_changed",
                    )
            save(self.root / (generation + ".decisions"), canonical(decisions))
            destination = self.reader / (generation + ".json")
            save(destination, canonical(model))
            hashed(destination, generation)
            # Durable uncertainty fence precedes the only public mutation. No automatic retry.
            save(self.pending, generation.encode())
            with exclusive(self.drain):
                require(self.current() == plan["parent"], "generation_conflict")
                save(self.pointer, generation.encode(), replace=True)
            return self.status(generation)

    def reconcile(self, generation, observe=None):
        """Read only the exact attempted generation. Never retry a write after a timeout."""
        with exclusive(self.lock):
            if self.env == "production":
                from statground_readback import observe_public

                require(observe is None, "custom_observer_forbidden")
                observe = observe_public
            plan, model = self.plan(generation)
            require(
                self.pending.exists() and self.pending.read_text() == generation,
                "not_pending",
            )
            verified = self.root / (generation + ".verified")
            if verified.exists():
                require(
                    self.current() == generation
                    and strict_json(verified.read_bytes())["generation"] == generation,
                    "proof_conflict",
                )
                outcome = "verified"
            elif self.current() == plan["parent"]:
                outcome = "not_active"
            else:
                require(self.current() == generation, "generation_conflict")
                _, before = self.history(plan["parent"])
                try:
                    proof = observe(generation, model, before, plan["content_id"])
                except Invalid:
                    # A definite mismatch undoes additions/revisions only. Never revive removed data.
                    if plan["action"] in HIDE:
                        return self.status(generation)
                    with exclusive(self.drain):
                        save(self.pointer, plan["parent"].encode(), replace=True)
                    outcome = "reverted"
                else:
                    require(
                        proof and proof["generation"] == generation,
                        "missing_observation",
                    )
                    save(self.root / (generation + ".verified"), canonical(proof))
                    outcome = "verified"
            save(self.root / (generation + ".outcome"), outcome.encode())
            os.replace(self.pending, self.root / (generation + ".attempt"))
            fd = os.open(self.root, os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            return self.status(generation)

    def status(self, generation):
        plan, _ = self.plan(generation)
        outcome = self.root / (generation + ".outcome")
        pending = self.pending.exists() and self.pending.read_text() == generation
        state = (
            "unknown"
            if pending
            else outcome.read_text()
            if outcome.exists()
            else "candidate"
        )
        active = generation == self.current()
        proof = {}
        if state == "verified":
            record = strict_json((self.root / (generation + ".verified")).read_bytes())
            require(record["generation"] == generation, "invalid_proof")
            if self.env == "production":
                require(record["environment"] == self.env, "invalid_proof")
                proof = {k: record[k] for k in ("observed_at", "consumer_sha256")}
        item = plan["inventory"][plan["content_id"]]
        return {
            "environment": self.env,
            "service": "statground",
            "content_id": plan["content_id"],
            "revision": item["visible"],
            "generation": generation,
            "active": active,
            "verification": state,
            **proof,
            "visibility": item["state"],
            "published": active
            and self.env == "production"
            and state == "verified"
            and item["state"] == "public",
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=["candidate", "preview", "activate", "reconcile", "status"]
    )
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    try:
        cfg = strict_json(private_path(args.config).read_bytes())
        auth = Authority(
            cfg["environment"],
            {k: bytes.fromhex(v) for k, v in cfg["review"].items()},
            cfg["principals"],
        )
        require(auth.environment == "production", "use_isolated_harness")
        pub = Publisher(Path(cfg["owner"]), Path(cfg["root"]), auth)
        raw = sys.stdin.buffer.read(16385)
        require(len(raw) <= 16384, "size")
        data = strict_json(raw)
        if args.command == "reconcile":
            result = pub.reconcile(data["generation"])
        else:
            result = getattr(pub, args.command)(**data)
        print(canonical(result).decode())
    except (
        Blocked,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        IndexError,
        OSError,
        sqlite3.Error,
        RecursionError,
    ):
        parser.error(
            "Publication not confirmed. Inspect private status before any new decision."
        )


if __name__ == "__main__":
    main()
