"""Private single-host Statground TEST owner. No publisher or shared database."""

import secrets
import time
from contextlib import closing
from datetime import datetime, timezone
from uuid import UUID

from agent_jobs import operation_key
from editorial_evidence import LANGUAGES, TYPES, Invalid, preview, require, validate
from owned_publication import (
    HEX,
    ID,
    Jobs,
    canonical,
    digest,
    matches,
    strict_json,
    timestamp,
    verify_receipt,
)

KIND = "statground.editorial.review"
SERVICE = "statground"
ENV = "testgo"
SCHEMA = "statground.editorial.test.v1"
MAX_PACKAGE = 192 * 1024


def uuid7():
    # RFC 9562: Unix milliseconds, version, rand_a, variant, rand_b.
    return str(
        UUID(
            int=((time.time_ns() // 1_000_000) << 80)
            | (7 << 76)
            | (secrets.randbits(12) << 64)
            | (2 << 62)
            | secrets.randbits(62)
        )
    )


def head(db, lane):
    return db.execute("SELECT generation FROM shadow_heads WHERE lane=?", (lane,)).fetchone()


def point(db, lane, job):
    db.execute(
        "INSERT INTO shadow_heads VALUES(?,?) ON CONFLICT(lane) DO UPDATE SET generation=excluded.generation",
        (lane, job),
    )


def lookup(db, job):
    return Jobs.row(db.execute("SELECT * FROM jobs WHERE id=?", (job,)).fetchone())


def latest(db, lane):
    row = head(db, lane)
    return lookup(db, row[0]) if row else None


def status(job, detailed=False):
    saved = job["receipt"]
    result = {
        "service": SERVICE,
        "environment": ENV,
        "job_id": job["job_id"],
        "state": job["state"],
        "checkpoint": job["checkpoint"],
        "observed_at": job["updated_at"],
        "one_off_test_only": True,
    }
    if job["reason"]:
        result["reason"] = job["reason"]
    if detailed:
        summary = saved["summary"]
        incomplete = summary.get("missing") or summary.get("stale")
        result.update(
            execution="completed",
            verification="failed" if job["reason"] else "unconfirmed" if incomplete else "passed",
            editorial=saved["summary"],
        )
    return result


def translation_state(draft, previous, source_revision):
    old = previous.get("translations", {})
    revisions = {}
    stale = set(previous.get("stale", []))
    for lang, translated in draft.translations.items():
        prior = old.get(lang, {})
        fingerprint = digest(canonical(translated.model_dump(exclude={"parent"})))
        if fingerprint == prior.get("digest"):
            require(translated.parent in (None, prior["revision"]), "translation_conflict")
            revisions[lang] = prior
        else:
            require(translated.parent == prior.get("revision"), "translation_conflict")
            revisions[lang] = {
                "revision": uuid7(),
                "source_revision": source_revision,
                "digest": fingerprint,
            }
        stale.discard(lang)
    for lang, row in old.items():
        if lang not in revisions and lang in draft.targets:
            if row["source_revision"] != source_revision or lang in stale:
                revisions[lang] = row
                stale.add(lang)
            else:
                raise Invalid("translation_missing")
    return {
        "translations": revisions,
        "missing": sorted(set(draft.targets) - revisions.keys()),
        "stale": sorted(stale.intersection(draft.targets)),
    }


def build_summary(db, draft, catalog):
    old = latest(db, "draft:" + draft.key)
    previous = old["receipt"]["summary"] if old else {}
    require(previous.get("revision") == draft.parent, "revision_conflict")
    if old:
        require(
            previous["language"] == draft.language
            and previous["kind"] == draft.kind
            and previous["origin"] == catalog.origin
            and previous["editorial_state"] != "archived",
            "identity_conflict",
        )
    # Reject re-keying an existing original, even if a new client and target were registered.
    fingerprint = digest(
        canonical(
            [
                draft.language,
                draft.original.body,
                draft.claim.model_dump() if draft.claim else None,
            ]
        )
    )
    index = "original:" + fingerprint
    existing = db.execute("SELECT job_id FROM request_keys WHERE key=?", (index,)).fetchone()
    if existing:
        require(
            lookup(db, existing[0])["request"]["target"] == draft.key,
            "duplicate_manuscript",
        )
    source_revision = draft.source_revision(catalog)
    translations = translation_state(draft, previous, source_revision)
    now = timestamp()
    summary = dict(
        content_id=previous.get("content_id") or uuid7(),
        revision=uuid7(),
        parent=draft.parent,
        source_revision=source_revision,
        language=draft.language,
        available=[draft.language, *sorted(draft.translations)],
        kind=draft.kind,
        origin=catalog.origin,
        created_at=previous.get("created_at", now),
        modified_at=now,
        editorial_state="review_required",
        approval="pending",
        preview="pending",
        publication="unpublished",
        production=False,
        **translations,
    )
    summary["checks"] = {
        "sources": "passed",
        "links": "passed",
        "numbers": "passed" if draft.claim else "na",
        "translations": "incomplete" if summary["stale"] or summary["missing"] else "passed",
    }
    summary["sources"] = [
        {
            "id": k,
            "provider": catalog.sources[k].provider,
            "revision": catalog.sources[k].revision,
            "checked_at": catalog.sources[k].checked_at,
        }
        for k in draft.sources
    ]
    summary["related"] = [
        {
            "service": catalog.related[k].service,
            "id": catalog.related[k].content_id,
            "checked_at": catalog.related[k].checked_at,
        }
        for k in draft.related
    ]
    if draft.claim:
        analysis = catalog.results[draft.claim.result_id]
        summary["analysis"] = {
            **draft.claim.model_dump(),
            "run": analysis.run,
            "revision": analysis.revision,
            "method": analysis.method,
            "dataset": analysis.dataset,
            "mode": analysis.mode,
            "proof": analysis.proof,
            "scope": analysis.scope,
            "source": analysis.source,
            "missing": analysis.missing,
            "filters": analysis.filters,
            "exclusions": analysis.exclusions,
            "observed_at": catalog.sources[analysis.source].observed_at,
        }
        if draft.figure:
            summary["figure"] = {
                "type": draft.figure,
                "axis": analysis.unit,
                "result_id": analysis.result_id,
                "revision": analysis.revision,
            }
    return index, summary


class Intake:
    """An immutable owner selection. Untrusted tools may never replace the package or actor."""

    def __init__(self, root, package):
        require(
            isinstance(package, dict)
            and set(package)
            == {
                "schema",
                "environment",
                "author",
                "target",
                "draft",
                "catalog",
                "sha256",
            }
            and package["schema"] == SCHEMA
            and package["environment"] == ENV
            and matches(ID, package["target"])
            and matches(ID, package["author"]),
            "invalid_selection",
        )
        self.raw = canonical({"draft": package["draft"], "catalog": package["catalog"]})
        require(
            len(self.raw) <= MAX_PACKAGE and digest(self.raw) == package["sha256"],
            "unregistered_selection",
        )
        self.author = package["author"]
        self.target = package["target"]
        self.request = {
            "service": SERVICE,
            "environment": ENV,
            "job_type": KIND,
            "target": self.target,
            "operation": operation_key(KIND, "review", "one_off", self.target, ENV, package["sha256"]),
            "sha256": package["sha256"],
        }
        self.job_id = digest(canonical(self.request))
        self.jobs = Jobs(root)

    def definition(self):
        return {
            "job_type": KIND,
            "job_id": self.job_id,
            "service": SERVICE,
            "enabled": True,
            "schedule": "paused",
            "production": False,
            "environment": ENV,
            "mode": "review",
            "target": [self.target],
            "input": ["job_type"],
            "permission": "submit",
            "validator": "statground_editorial",
            "content_types": list(TYPES),
            "languages": list(LANGUAGES),
            "selection_sha256": self.request["sha256"],
        }

    def read(self, job_id, detailed):
        if not matches(HEX, job_id):
            return None
        job = self.jobs.get(job_id)
        if job and job["request"]["target"] == self.target:
            return status(job, detailed)
        if job_id == self.job_id:
            return {"service": SERVICE, "environment": ENV, "job_id": job_id, "state": "unknown"}
        return None

    def submit(self, actor):
        require(actor == self.author, "forbidden")
        with closing(self.jobs.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            existing = lookup(db, self.job_id)
            if existing:
                return status(existing)
            at = timestamp()
            record = {"submitted_by": actor, "history": ["submitted", "validating"]}
            reason = None
            try:
                payload = strict_json(self.raw)
                draft, catalog = validate(payload["draft"], payload["catalog"], datetime.now(timezone.utc))
                require(draft.key == self.target, "target_mismatch")
                index, summary = build_summary(db, draft, catalog)
                record.update(summary=summary, package=payload)
                state = "validated"
            except Invalid as exc:
                reason = str(exc)
                state = "failed"
                record["summary"] = {
                    "editorial_state": "validation_failed",
                    "approval": "none",
                    "publication": "unpublished",
                    "preview": "none",
                    "production": False,
                }
            record["history"].append(record["summary"]["editorial_state"])
            db.execute(
                "INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?)",
                (
                    self.job_id,
                    canonical(self.request),
                    state,
                    state,
                    at,
                    at,
                    reason,
                    canonical(record),
                ),
            )
            if reason is None:
                db.execute(
                    "INSERT OR IGNORE INTO request_keys VALUES(?,?)",
                    (index, self.job_id),
                )
                point(db, "draft:" + self.target, self.job_id)
            return status(lookup(db, self.job_id))


# Separate trusted owner process only. These keys never enter MCP configuration.
TRANSITIONS = {
    "request_changes": ("reviewer", {"review_required"}, "changes_requested"),
    "approve": ("reviewer", {"review_required"}, "approved"),
    "preview": ("verifier", {"approved"}, "test_verified"),
    "publish_shadow": ("publisher", {"test_verified"}, "published_shadow"),
    "withdraw": ("publisher", {"published_shadow"}, "withdrawn"),
    "archive": ("reviewer", {"withdrawn", "changes_requested"}, "archived"),
}


class Review:
    """Verify separate, revision-bound owner receipts. Only a private shadow pointer can change."""

    def __init__(self, jobs, keys):
        require(
            set(keys) == {"reviewer", "verifier", "publisher"}
            and all(isinstance(k, bytes) and len(k) == 32 for k in keys.values())
            and len(set(keys.values())) == 3,
            "invalid_roles",
        )
        self.jobs = jobs
        self.keys = keys

    def apply(self, receipt):
        stage = receipt.get("stage")
        require(stage in TRANSITIONS, "forbidden")
        role, allowed, new_state = TRANSITIONS[stage]
        signed = verify_receipt(self.keys[role], receipt)
        with closing(self.jobs.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            job = lookup(db, signed["job_id"])
            require(
                job and not job["reason"] and job["request"] == signed["request"],
                "unknown_job",
            )
            record = job["receipt"]
            summary = record["summary"]
            evidence = signed["evidence"]
            require(
                isinstance(evidence, dict)
                and set(evidence) == {"environment", "revision", "actor"}
                and evidence["environment"] == ENV
                and evidence["revision"] == summary["revision"],
                "revision_conflict",
            )
            actor = evidence["actor"]
            require(
                matches(ID, actor)
                and actor != record["submitted_by"]
                and all(
                    actor != prior["evidence"]["actor"] or TRANSITIONS[prior["stage"]][0] == role
                    for prior in record["history"]
                    if isinstance(prior, dict)
                ),
                "role_conflict",
            )
            lane = job["request"]["target"]
            pointer = "shadow:" + lane
            current = head(db, pointer)
            if stage == "withdraw":
                require(current and current[0] == job["job_id"], "revision_conflict")
            else:
                require(head(db, "draft:" + lane)[0] == job["job_id"], "revision_conflict")
            if stage == "publish_shadow" and summary["editorial_state"] == new_state:
                require(current and current[0] == job["job_id"], "revision_conflict")
                return status(job, True)
            require(summary["editorial_state"] in allowed, "transition_denied")
            if stage in ("approve", "preview", "publish_shadow"):
                package = record["package"]
                require(
                    digest(canonical(package)) == job["request"]["sha256"],
                    "generation_mismatch",
                )
                draft, catalog = validate(package["draft"], package["catalog"], datetime.now(timezone.utc))
                require(
                    not summary["stale"] and not summary["missing"],
                    "translation_incomplete",
                )
            if stage == "approve":
                summary["approval"] = "approved"
            elif stage == "preview":
                views = {k: preview(draft, catalog, k) for k in summary["available"]}
                record["views"] = views
                summary.update(preview="verified", generation=digest(canonical([package, views])))
                job["state"] = "test_verified"
            elif stage == "publish_shadow":
                require(
                    summary["generation"] == digest(canonical([package, record["views"]])),
                    "generation_mismatch",
                )
                if current and current[0]:
                    prior = lookup(db, current[0])["receipt"]
                    prior["summary"]["publication"] = "superseded"
                    db.execute(
                        "UPDATE jobs SET receipt=?,updated_at=? WHERE id=?",
                        (canonical(prior), timestamp(), current[0]),
                    )
                point(db, pointer, job["job_id"])
                summary["publication"] = "shadow_only"
            elif stage == "withdraw":
                point(db, pointer, "")
                summary["publication"] = "withdrawn"
            summary["editorial_state"] = new_state
            record["history"].append(signed)
            db.execute(
                "UPDATE jobs SET receipt=?, state=?, checkpoint=?,updated_at=? WHERE id=?",
                (
                    canonical(record),
                    job["state"],
                    job["state"],
                    timestamp(),
                    job["job_id"],
                ),
            )
            return status(lookup(db, job["job_id"]), True)


def register(gateway, state, config, profiles, reader_subject):
    """Opt in separately per OAuth binding. Never grant a service capability here."""
    if "statground_editorial" not in config:
        return
    spec = config["statground_editorial"]
    require(
        SERVICE in gateway.cases
        and isinstance(spec, dict)
        and set(spec) == {"selection", "operator", "reader"}
        and isinstance(spec["operator"], str)
        and (spec["reader"] is None or isinstance(spec["reader"], str)),
        "invalid_registration",
    )
    operator = ("operator", spec["operator"])
    observer = (reader_subject, spec["reader"])
    require(
        operator in profiles and "submit" in profiles[operator][1].get(SERVICE, ()),
        "forbidden",
    )
    if spec["reader"] is not None:
        require(
            observer in profiles and set(profiles[observer][1].get(SERVICE, ())) == {"read", "evidence"},
            "forbidden",
        )
    intake = Intake(state.with_suffix(".statground-editorial"), spec["selection"])
    require(
        profiles[operator][0] == intake.author and KIND not in gateway.jobs,
        "invalid_registration",
    )
    gateway.jobs[KIND] = intake.definition()
    gateway.editorial = intake
    gateway.editorial_clients = {operator, observer}


def main():
    """Offline operator entry. No submit alias, key creation or publication target."""
    import argparse
    import sqlite3
    import sys
    from pathlib import Path

    from editorial_evidence import economic_result
    from owned_publication import Blocked, private_path

    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check-selection")
    replay = commands.add_parser("economics")
    replay.add_argument("country", choices=("KOR", "JPN", "USA"))
    replay.add_argument("method", choices=("count", "mean", "min", "max"))
    decision = commands.add_parser("decision")
    decision.add_argument("--owner", type=Path, required=True)
    decision.add_argument("--review-keys", type=Path, required=True)
    options = parser.parse_args()
    try:
        raw = sys.stdin.buffer.read(MAX_PACKAGE + 1)
        require(len(raw) <= MAX_PACKAGE, "invalid_size")
        if options.command == "economics":
            result = economic_result(raw, options.country, options.method)
        elif options.command == "check-selection":
            # Exercise exactly the registered path in disposable state. Never use the operator journal.
            from tempfile import TemporaryDirectory

            with TemporaryDirectory() as root:
                owner = Intake(root, strict_json(raw))
                result = owner.submit(owner.author)
                result["disposable"] = True
        else:
            root = private_path(options.owner, directory=True)
            private_path(root / "jobs.sqlite3")
            keyfile = private_path(options.review_keys)
            require(root.resolve() not in keyfile.resolve().parents, "invalid_custody")
            require(keyfile.stat().st_size <= 1024, "invalid_roles")
            keys = {k: bytes.fromhex(v) for k, v in strict_json(keyfile.read_bytes()).items()}
            result = Review(Jobs(root), keys).apply(strict_json(raw))
        print(canonical(result).decode())
        return int(result["state"] == "failed") if options.command == "check-selection" else 0
    except (KeyError, TypeError, ValueError, OSError, AttributeError, RecursionError, sqlite3.Error, Blocked):
        parser.error("Invalid private TEST input, receipt or state")


if __name__ == "__main__":
    raise SystemExit(main())
