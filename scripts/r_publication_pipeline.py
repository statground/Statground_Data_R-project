"""One isolated request on stdin. No scheduler, external clients, live mode or MCP submit path."""

import argparse
import base64
import json
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

from agent_jobs import operation_key, qualifies
from collection_jobs import KST, execution_id
from owned_publication import canonical, strict_json
from r_publication_candidates import (
    JOBS,
    ROOTS,
    Blocked,
    build,
    hexadecimal,
    inspect_collection,
    instant,
    require,
    sha,
    validate_receipt,
    verify,
)
from r_publication_seo import verify_pages

LIMIT = 16 * 1024**2
STAGES = (
    "received",
    "load_verified",
    "candidate",
    "manifest",
    "approved",
    "cdn",
    "consumer",
    "readback",
    "browser_seo",
    "snapshot",
)
REPOSITORIES = {key: "statground/web-r_CDN2_" + key for key in ROOTS if key != "admin"}


def identity(plan):
    target = [plan["area"], plan["scope"], plan["run_id"], plan["generation"], plan["previous_good"]]
    revision = sha([plan["source_revision"], plan["generator_revision"], plan["receipt_sha256"]])
    return operation_key(plan["job_type"], "fixture", plan["slot"], target, "isolated", revision)


def prepare(request, journal):
    """Owner preview for review. A manifest has no delivery or approval authority."""
    plan = request["plan"]
    if plan["area"] == "admin" and request["receipt"]["job_type"] == "r.cdn":
        require(journal.snapshot_receipt(plan["parent_job_id"]) == request["receipt"], "cdn_unconfirmed")
    manifest, files = build(plan, request["receipt"], request["item"])
    verify(manifest, files)
    return {
        "state": "prepared",
        "job_id": identity(plan),
        "manifest": manifest,
        "stages": list(STAGES[:4]),
        "published": False,
        "schedule": "paused",
    }


def admission(plan, item, manifest, current, approval):
    area = plan["area"]
    task = plan["job_type"]
    job = JOBS[task]
    require(job["schedule"] == "paused" and not job["enabled"] and not job["production"], "registry_changed")
    require(
        hexadecimal(plan["previous_good"])
        and current["generation_id"] == plan["previous_good"]
        and current["generation"] != plan["generation"],
        "generation_conflict",
    )
    require(hexadecimal(current["pin"], 40) and plan["previous_pin"] == current["pin"], "consumer_pin")
    require(
        hexadecimal(plan["serving_revision"], 40) and current["serving_revision"] == plan["serving_revision"],
        "serving_revision_changed",
    )
    require(
        current["authorized"] is True
        and current["withdrawn"] is False
        and instant(plan["observed_at"]) < instant(current["valid_until"]),
        "rights_or_withdrawal",
    )
    require(
        approval.get("actor") == "fixture-owner"
        and approval.get("scope") == task
        and approval.get("environment") == "isolated",
        "approval_missing",
    )
    require(approval.get("item_sha256") == sha(item) == current["item_sha256"], "manuscript_changed")
    require(
        approval["operation_key"] == identity(plan)
        and approval["generation_id"] == manifest["generation_id"]
        and approval["current_sha256"] == sha(current),
        "approval_changed",
    )
    require(
        instant(approval["valid_from"]) <= instant(plan["observed_at"]) < instant(approval["valid_until"]),
        "stale_approval",
    )
    slot = instant(plan["slot"]).astimezone(KST)
    if area == "admin":
        require(qualifies(task, {"completed_parent": manifest["lineage"]["completed"]}), "snapshot_parent")
        return
    require(
        (item["id"], item["order"], item["first_published"])
        == (current["id"], current["order"], current["first_published"]),
        "identity_or_order_changed",
    )
    require(slot.second == slot.microsecond == 0, "slot")
    if task == "r.cdn":
        require((slot.hour, slot.minute) == (23, 7), "slot")
        return
    # A recorded fixture proves only that the checks can be evaluated offline.
    # No request field is ever accepted as an actual scheduler credential.
    event = plan["trigger"]
    require(
        slot.minute in (7, 37)
        and canonical(event)
        == canonical(
            {
                "origin": "synthetic-schedule",
                "ref": "refs/heads/main",
                "attempt": 1,
                "slot": plan["slot"],
                "workflow": "r-project-community-publication.yml",
                "environment": "web-r-community-publication",
                "repository": "statground/Statground_Data_R-project",
                "sha": plan["generator_revision"],
                "cancelled": False,
                "collect": "skipped",
                "cdn_export": "skipped",
            }
        )
        and sha(event) == approval["trigger_sha256"],
        "natural_schedule_required",
    )
    require(
        isinstance(plan["reader_epochs"], dict)
        and plan["reader_epochs"]
        and all(k and v for k, v in plan["reader_epochs"].items())
        and plan["reader_epochs"] == current["reader_epochs"]
        and current.get("reason") != "qualified_reader_epoch_changed",
        "qualified_reader_epoch_changed",
    )
    require(plan["generation"] > current["generation"], "generation_conflict")
    require(
        current["locale_parent"] == plan["locale_parent"]
        and hexadecimal(plan["locale_parent"])
        and current["authority"]
        == {
            k: item[k]
            for k in ("withdrawal_revision", "account_authority_revision", "category_authority_revision")
        },
        "parent_authority_changed",
    )


def delivery(manifest, files, evidence):
    """Validate captured Git and transport separately from consumer, public and browser evidence."""
    area = manifest["area"]
    pin = evidence["pin"]
    require(
        hexadecimal(pin, 40)
        and evidence["repository"] == REPOSITORIES[area]
        and evidence["git"] == {p: sha(data) for p, data in files.items()},
        "git_inventory",
    )
    require(files.keys() == evidence["responses"].keys(), "cdn_inventory")
    for path, response in evidence["responses"].items():
        raw = base64.b64decode(response["body64"], validate=True)
        require(
            response["http"] == 200
            and response["version"] == pin
            and response["encoding"] == "identity"
            and response["mime"].split(";")[0] == "application/json"
            and response["transferred"] == len(raw)
            and raw == files[path],
            "cdn_transfer",
        )
        directives = {x.strip().lower() for x in response["cache"].split(",")}
        require(
            "public" in directives
            and not directives & {"no-store", "no-cache", "private"}
            and any(x.startswith("max-age=") and x[8:].isdigit() and int(x[8:]) > 0 for x in directives),
            "cdn_cache",
        )
    require(evidence["consumer_pin"] == evidence["reader_pin"] == pin, "consumer_pin")
    require(
        evidence["served_generation"] == evidence["reader_generation"] == manifest["generation_id"]
        and evidence["native_generation"] == manifest["generation"],
        "public_generation_mismatch",
    )


def goal7e_packet(manifest, files, evidence):
    """Supply only the selected data contract to Goal 7-E assets.matrix. Other scopes stay unknown."""
    verify(manifest, files)
    delivery(manifest, files, evidence)
    area = manifest["area"]
    row = {
        k: evidence[k]
        for k in (
            "pin",
            "repository",
            "reader_pin",
            "consumer_pin",
            "reader_generation",
            "served_generation",
            "rollback",
            "fallback_verified",
        )
    }
    row.update(
        generation=manifest["generation_id"],
        previous_good=manifest["previous_good"],
        entries={p: manifest["files"][p] for p in ROOTS[area]},
        responses={p: evidence["responses"][p] for p in ROOTS[area]},
    )
    return {"contracts": {"web-r-" + area: row}}


def simulate(request, manifest, files):
    plan = request["plan"]
    evidence = request["evidence"]
    if plan["area"] == "admin":
        require(
            evidence["snapshot_sha256"] == sha(files[ROOTS["admin"][0]])
            and evidence["previous_good"] == plan["previous_good"],
            "snapshot_readback",
        )
        return ["snapshot"]
    require(
        evidence["pin"] == request["approval"]["pin"]
        and evidence["fallback_verified"] is True
        and hexadecimal(evidence["rollback"], 40)
        and evidence["rollback"] == request["approval"]["rollback"]
        and evidence["previous_pin"] == plan["previous_pin"]
        and evidence["previous_good"] == plan["previous_good"],
        "release_unapproved",
    )
    delivery(manifest, files, evidence)
    require(evidence["pages"]["origin"] == request["approval"]["origin"], "host_changed")
    verify_pages(
        plan["area"],
        request["item"],
        manifest["generation_id"],
        evidence["pages"],
        request["approval"]["budget_ms"],
    )
    return ["cdn", "consumer", "readback", "browser_seo"]


class Journal:
    """Single-machine, owner-private simulation only. No lease or production authorization."""

    def __init__(self, directory):
        path = Path(directory)
        path.mkdir(mode=0o700, exist_ok=True)
        require(
            not path.is_symlink() and path.stat().st_uid == os.getuid() and not path.stat().st_mode & 0o077,
            "private_directory_required",
        )
        self.file = path / "isolated.sqlite3"
        require(not self.file.is_symlink(), "private_directory_required")
        with closing(self.connect()) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs(
                    id TEXT PRIMARY KEY, business TEXT UNIQUE, area TEXT, request_hash TEXT,
                    result BLOB, before_head BLOB, after_head BLOB, manifest BLOB);
                CREATE TABLE IF NOT EXISTS heads(area TEXT PRIMARY KEY, head BLOB);
                CREATE TABLE IF NOT EXISTS blobs(digest TEXT PRIMARY KEY, body BLOB);
                CREATE TABLE IF NOT EXISTS uncertain(area TEXT PRIMARY KEY, job TEXT UNIQUE);
            """)

    def connect(self):
        return sqlite3.connect(self.file, timeout=5, isolation_level=None)

    def head(self, area):
        with closing(self.connect()) as db:
            row = db.execute("SELECT head FROM heads WHERE area=?", (area,)).fetchone()
            return json.loads(row[0]) if row else None

    def artifacts(self, job_id):
        with closing(self.connect()) as db:
            row = db.execute("SELECT manifest FROM jobs WHERE id=?", (job_id,)).fetchone()
            require(row, "unknown_job")
            manifest = json.loads(row[0])
            files = {}
            for path, entry in manifest["files"].items():
                blob = db.execute("SELECT body FROM blobs WHERE digest=?", (entry["sha256"],)).fetchone()
                require(blob, "manifest_files")
                files[path] = blob[0]
            verify(manifest, files)
            return manifest, files

    @staticmethod
    def _cdn_parent(db, key):
        row = db.execute(
            """SELECT jobs.result,jobs.manifest FROM jobs JOIN heads USING(area)
                            WHERE jobs.id=? AND jobs.after_head=heads.head
                            AND NOT EXISTS (SELECT 1 FROM uncertain WHERE uncertain.area=jobs.area)""",
            (key,),
        ).fetchone()
        require(row, "cdn_unconfirmed")
        result, manifest = map(json.loads, row)
        require(
            result["job_type"] == "r.cdn"
            and result["state"] == "simulated"
            and result["stages"] == list(STAGES[:9]),
            "cdn_unconfirmed",
        )
        return {
            **manifest["lineage"],
            "job_type": "r.cdn",
            "workflow": "11",
            "job_id": key,
            "run_id": result["execution_id"],
            "artifact_sha256": manifest["generation_id"],
            "revision": manifest["generator_revision"],
            "scope": manifest["area"],
            "verified_at": result["readback_at"],
            "evidence_sha256": result["evidence_sha256"],
            "delivery_verified": True,
            "snapshot_needed": True,
        }

    def snapshot_receipt(self, key):
        """11 -> 19 requires the exact journaled simulation and its still-current head."""
        self.artifacts(key)
        with closing(self.connect()) as db:
            return self._cdn_parent(db, key)

    def run(self, request, *, lose_response=False):
        require(len(canonical(request)) <= LIMIT, "input_limit")
        plan, receipt, item = request["plan"], request["receipt"], request["item"]
        area = plan["area"]
        require(request["mode"] in ("candidate", "simulate"), "isolated_only")
        key = identity(plan)
        current = request["current"]
        fingerprint = sha([plan, request["approval"], current])
        with closing(self.connect()) as lookup:
            cached = lookup.execute("SELECT request_hash FROM jobs WHERE id=?", (key,)).fetchone()
        if cached:
            require(cached[0] == fingerprint, "approval_changed")
            validate_receipt(plan, receipt, item)
            manifest, files = self.artifacts(key)
        else:
            manifest, files = build(plan, receipt, item)
            verify(manifest, files)
        admission(plan, item, manifest, current, request["approval"])
        # Parent delivery is unique irrespective of notification slot. A reviewed edit keeps its identity.
        if area == "admin":
            business = sha([area, receipt["job_type"], receipt["run_id"]])
        else:
            business = sha(
                [
                    area,
                    item["source_id"] if area == "packages" else None,
                    item["id"],
                    item["revision"],
                    item["translation_revision"],
                ]
            )
        head = {k: current[k] for k in ("generation_id", "generation", "pin", "serving_revision")}
        after = dict(
            head,
            generation_id=manifest["generation_id"],
            generation=manifest["generation"],
            pin=request["approval"]["pin"],
            serving_revision=request["approval"]["next_serving_revision"],
        )
        require(
            hexadecimal(after["serving_revision"], 40)
            and hexadecimal(after["pin"], 40)
            and after["pin"] != head["pin"],
            "release_unapproved",
        )
        with closing(self.connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            prior = db.execute(
                "SELECT id,request_hash,result,manifest FROM jobs WHERE business=? OR id=?", (business, key)
            ).fetchone()
            if prior:
                old = json.loads(prior[2])
                require(
                    json.loads(prior[3])["lineage"]["artifact_sha256"] == receipt["artifact_sha256"],
                    "revision_conflict",
                )
                if prior[0] != key or old["state"] != "candidate" or request["mode"] == "candidate":
                    return old
                require(prior[1] == fingerprint, "approval_changed")
            require(
                not db.execute("SELECT 1 FROM uncertain WHERE area=?", (area,)).fetchone(),
                "reconcile_required",
            )
            if area == "admin" and receipt["job_type"] == "r.cdn":
                require(self._cdn_parent(db, receipt["job_id"]) == receipt, "cdn_unconfirmed")
                self.artifacts(receipt["job_id"])
            db.execute("INSERT OR IGNORE INTO heads VALUES (?,?)", (area, canonical(head)))
            require(
                db.execute("SELECT head FROM heads WHERE area=?", (area,)).fetchone()[0] == canonical(head),
                "generation_conflict",
            )
            stages = list(STAGES[:5])
            if request["mode"] == "simulate":
                stages.extend(simulate(request, manifest, files))
            result = {
                "job_id": key,
                "execution_id": old["execution_id"] if prior else execution_id(),
                "job_type": plan["job_type"],
                "generation_id": manifest["generation_id"],
                "state": "candidate" if request["mode"] == "candidate" else "simulated",
                "stages": stages,
                "environment": "isolated",
                "published": False,
                "schedule": "paused",
                "production": False,
            }
            # Store only new content-addressed bytes. Never replace an existing generation.
            for data in () if prior else files.values():
                db.execute("INSERT OR IGNORE INTO blobs VALUES (?,?)", (sha(data), data))
            if request["mode"] == "simulate":
                result["evidence_sha256"] = sha(request["evidence"])
                result["readback_at"] = plan["observed_at"]
            if lose_response:
                result["state"] = "reconcile_required"
                db.execute("INSERT INTO uncertain VALUES (?,?)", (area, key))
            elif result["state"] == "simulated":
                db.execute("UPDATE heads SET head=? WHERE area=?", (canonical(after), area))
            db.execute(
                """INSERT INTO jobs VALUES (?,?,?,?,?,?,?,?)
                          ON CONFLICT(id) DO UPDATE SET result=excluded.result""",
                (
                    key,
                    business,
                    area,
                    fingerprint,
                    canonical(result),
                    canonical(head),
                    canonical(after),
                    canonical(manifest),
                ),
            )
            db.commit()
            return result

    def reconcile(self, key, observed, *, authorized, rollback=False):
        """Explicit operator comparison. Never retry an ambiguous operation or undo a later edit."""
        require(authorized is True, "rights_or_withdrawal")
        with closing(self.connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT area,result,before_head,after_head FROM jobs WHERE id=?", (key,)
            ).fetchone()
            require(row, "unknown_job")
            area, raw, before, after = row
            result = json.loads(raw)
            current = db.execute("SELECT head FROM heads WHERE area=?", (area,)).fetchone()[0]
            seen = canonical(observed)
            if rollback:
                require(
                    result["state"] == "simulated"
                    and current == after == seen
                    and not db.execute("SELECT 1 FROM uncertain WHERE area=?", (area,)).fetchone(),
                    "rollback_conflict",
                )
                target, result["state"] = before, "rolled_back"
            else:
                require(
                    result["state"] == "reconcile_required"
                    and current == before
                    and (seen == before or (seen == after and len(result["stages"]) > 5)),
                    "unconfirmed",
                )
                target, result["state"] = seen, "simulated" if seen == after else "confirmed_unchanged"
                db.execute("DELETE FROM uncertain WHERE job=?", (key,))
            db.execute("UPDATE heads SET head=? WHERE area=?", (target, area))
            db.execute("UPDATE jobs SET result=? WHERE id=?", (canonical(result), key))
            db.commit()
            return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--private-dir", required=True)
    args = parser.parse_args()
    try:
        raw = sys.stdin.buffer.read(LIMIT + 1)
        require(len(raw) <= LIMIT, "input_limit")
        request = strict_json(raw)
        if request.get("mode") == "prepare":
            result = prepare(request, Journal(args.private_dir))
        elif request.get("mode") == "inspect_collection":
            result = inspect_collection(request["receipt"], request["receipt_sha256"])
        else:
            result = Journal(args.private_dir).run(request)
    except Blocked as error:
        result = {"state": "blocked", "reason": str(error)}
    except (
        ValueError,
        KeyError,
        TypeError,
        OSError,
        sqlite3.Error,
        SyntaxError,
        IndexError,
        AttributeError,
        OverflowError,
        RecursionError,
    ):
        result = {"state": "blocked", "reason": "invalid_input_or_journal"}
    print(json.dumps(result, sort_keys=True))
    return int(result["state"] not in ("prepared", "candidate", "simulated"))


if __name__ == "__main__":
    raise SystemExit(main())
