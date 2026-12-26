"""Sealed metadata and private sink tests. Never run the legacy fetch commands."""

import json
import os
import subprocess
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import yaml
from agent_jobs import DEFERRED, Busy
from collection_jobs import KST
from owned_publication import canonical
from r_collection_jobs import JOBS, Owner, Plan, describe
from r_collection_records import (
    AVAILABILITY,
    COMMUNITY,
    DIGEST,
    PACKAGE,
    SOCIAL,
    digest,
    sources,
)
from r_ecosystem_locales import SUPPORTED_LANGUAGES

ROOT = Path(__file__).resolve().parents[1]
DAY = datetime(2026, 12, 22, tzinfo=KST)
SOURCE = "community:stackoverflow:r"
VID = "abcDEF01234"


def post(provider=SOURCE, key="post1", **kw):
    return dict(
        source_id=provider,
        external_id=key,
        source_url="https://example.org/feed",
        canonical_url="https://example.org/" + key,
        title="R 4.6.0",
        author="A",
        language="en",
        published_at="2026-12-21T19:00:00+00:00",
        **kw,
    )


def package(version="1.0", provider="CRAN", title="R 4.6.0"):
    return {
        "source_id": provider,
        "source_url": "https://example.org/PACKAGES",
        "canonical_url": "https://example.org/pkg",
        "language": "en",
        "channel": {"CRAN": "CRAN", "Bioconductor": "release/bioc", "R-universe": "ropensci"}[provider],
        "dcf": f"Package: ExampleR\nVersion: {version}\nTitle: {title}\nLicense: MIT\nImports: stats\n",
    }


def video(**kw):
    row = post("youtube", VID, **kw)
    row["canonical_url"] = "https://www.youtube.com/watch?v=" + VID
    return row


class ROwnerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.binary = Path(cls.temp.name) / "collector"
        subprocess.run(
            ["go", "build", "-o", str(cls.binary), "./cmd/rproject-collector"],
            cwd=ROOT,
            check=True,
            env={**os.environ, "GOPROXY": "off", "GOTOOLCHAIN": "local"},
        )

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.owner = Owner(self.directory, self.binary, lambda: self.clock)

    def plan(self, kind, rows, day=0, hour=6, **overrides):
        h, m = JOBS[kind].slot.replace("*", str(hour)).split(":")
        self.clock = DAY.replace(hour=int(h), minute=int(m)) + timedelta(days=day)
        env = {
            "schema": "sg.r.fixture.v1",
            "job_type": kind,
            "observed_at": self.clock.isoformat(),
            "source_watermark": (self.clock - timedelta(minutes=5)).isoformat(),
            "checkpoint": digest([kind, day, hour]),
            "provider_ok": True,
            "rights": "fixture_metadata_only",
        }
        env["parents" if kind == DIGEST else "items"] = rows
        buf = canonical({**env, **overrides})
        return Plan(kind, self.clock, "a" * 40, digest(buf), frozenset({"dot", "gemini"})), buf

    def collect(self, *a, **kw):
        plan, payload = self.plan(*a, **kw)
        result = self.owner.run(plan, "dot", payload)
        self.assertFalse(result["eligible_for_7d"] or result["eligible_for_19"])
        self.assertIsNone(result["generation"])
        self.assertEqual(result["publication"], "blocked")
        return result

    def items(self, receipt):
        self.assertTrue(receipt["verified"], receipt)
        with self.owner.db() as db:
            raw = db.execute("SELECT body FROM delivery WHERE id=?", (receipt["job_id"],)).fetchone()[0]
        self.assertEqual(digest(raw), receipt["result_hash"])
        return json.loads(raw)["items"]

    def test_package_providers_versions_metadata_no_implicit_removal(self):
        group = [package(), package(), package(provider="Bioconductor"), package(provider="R-universe")]
        result = self.collect(PACKAGE, group)
        first = self.items(result)
        self.assertEqual(result["metrics"], {"duplicates": 1, "rows": 3})
        self.assertEqual(len({v["entity"] for v in first}), 3)
        self.assertEqual(first[0]["metadata"]["license"], "MIT")
        self.assertEqual(first[0]["metadata"]["imports"], "stats")
        self.assertEqual(len(first[0]["collector_payload_hash"]), 64)
        for day, row, expected in [
            (1, package("2.0"), "version"),
            (2, package("2.0", title="New"), "metadata"),
            (3, package("2.0", title="New"), "unchanged"),
        ]:
            (current,) = self.items(self.collect(PACKAGE, [row], day))
            self.assertEqual(current["change"], expected)
            self.assertEqual(current["entity"], first[0]["entity"])
        self.assertFalse(self.collect(PACKAGE, [], 4)["verified"])
        with self.owner.db() as db:
            for original in first:
                version = self.owner._previous(db, original["version_id"])
                self.assertEqual(version["metadata"]["version"], "1.0")
                self.assertEqual(version["entity"], original["entity"])
            latest = self.owner._previous(db, first[0]["entity"])
            self.assertEqual(latest["metadata"]["version"], "2.0")
        (corrected,) = self.items(self.collect(PACKAGE, [package("1.0", title="Corrected")], 5))
        self.assertEqual(corrected["change"], "metadata")
        self.assertEqual(corrected["version_id"], first[0]["version_id"])
        with self.owner.db() as db:
            self.assertEqual(self.owner._previous(db, corrected["entity"])["metadata"]["version"], "2.0")

    def test_social_preserves_identity_and_translation_provenance(self):
        original = post("r-bloggers")
        rows = [original, original, post("R_Foundation"), video()]
        initial = self.items(self.collect(SOCIAL, rows))
        self.assertEqual(len(initial), 3)
        review = {
            "ko": {
                "source_revision": initial[0]["source_revision"],
                "revision": "b" * 64,
                "validation": "verified",
            }
        }
        (same,) = self.items(self.collect(SOCIAL, [dict(original, translations=review)], 1))
        self.assertEqual(same["source_revision"], initial[0]["source_revision"])
        self.assertNotIn("ko", same["translation"]["pending"])
        (new,) = self.items(self.collect(SOCIAL, [dict(original, title="R 4.6.1", translations=review)], 2))
        self.assertEqual(new["entity"], same["entity"])
        self.assertTrue(new["translation"]["reviews"]["ko"]["stale"])
        self.assertEqual(set(new["translation"]["pending"]), set(SUPPORTED_LANGUAGES) - {"en"})
        self.assertEqual(new["canonical_url"], original["canonical_url"])

    def test_event_reschedule_cancel_end_and_incomplete(self):
        event = {
            "start": "2027-01-03T10:00:00+09:00",
            "end": "2027-01-03T12:00:00+09:00",
            "timezone": "Asia/Seoul",
            "format": "online",
            "url": "https://example.org/r",
            "venue": "online",
            "status": "scheduled",
        }
        for day, state, change in [
            (0, "scheduled", "new"),
            (1, "changed", "rescheduled"),
            (2, "cancelled", "cancelled"),
        ]:
            if day == 1:
                event["start"] = "2027-01-03T11:00:00+09:00"
            row = post(
                "community:posit:events",
                event=dict(event, status=state),
                packages=["ExampleR"],
                related=["R"],
            )
            (saved,) = self.items(self.collect(COMMUNITY, [row], day))
            self.assertEqual(saved["change"], change)
            self.assertNotEqual(saved["event"]["start"], saved["published_at"])
        self.assertFalse(self.collect(COMMUNITY, [post("community:posit:events")], 3)["verified"])
        with self.owner.db() as db:
            self.assertEqual(self.owner._previous(db, saved["entity"])["event"]["status"], "cancelled")

    def test_legacy_blog_and_mastodon_keys(self):
        original = post("r-bloggers")
        alias = dict(original, external_id="second", canonical_url="http://EXAMPLE.ORG/post1/?utm_source=r")
        a, b, c = self.items(self.collect(SOCIAL, [original, alias, post("R_Foundation")]))
        self.assertEqual(a["url_hash"], digest(original["canonical_url"].encode()))
        self.assertEqual(a["url_hash"], b["url_hash"])
        self.assertEqual(b["duplicate_of"], a["entity"])
        self.assertEqual(b["canonical_url"], alias["canonical_url"])
        self.assertEqual(c["status_id"], "post1")
        self.assertNotIn("duplicate_of", c)

    def test_video_status_requires_response_evidence_and_preserves_last_known(self):
        self.collect(SOCIAL, [video()])
        public = {"privacyStatus": "public", "uploadStatus": "processed"}
        for hour, (evidence, state, active) in enumerate(
            [
                ({"status": public}, "public", True),
                ({"failure": "temporary"}, "temporary_failure", True),
                ({"restriction": "access"}, "access_restricted", True),
                ({"restriction": "region"}, "region_restricted", True),
                ({"status": {"uploadStatus": "rejected"}}, "unknown", True),
                ({"status": {"privacyStatus": "private"}}, "private", False),
                ({"response_id": "wrong", "status": public}, "unknown", False),
                ({"status": {"uploadStatus": "deleted"}}, "deleted", False),
            ],
            6,
        ):
            row = video(**({"response_id": VID} | evidence))
            (item,) = self.items(self.collect(AVAILABILITY, [row], hour=hour))
            self.assertEqual((item["observation"], item["active"]), (state, active))
            self.assertEqual(item["external_id"], VID)
        self.assertFalse(self.collect(AVAILABILITY, [video()] * 31, hour=15)["verified"])

    def test_digest_verified_parents_kst_dedup_and_missing_only(self):
        origin = dict(post(), canonical_url="https://example.org/post1?utm_medium=x")
        parent = self.collect(
            COMMUNITY,
            [
                origin,
                post("reddit:r/rstats", "post2") | {"canonical_url": "https://example.org/post1"},
                post("community:posit:events", "post3"),
            ],
        )
        result = self.collect(DIGEST, [parent["job_id"]])
        (item,) = self.items(result)
        self.assertEqual(result["metrics"]["excluded"], 1)
        self.assertEqual(result["metrics"]["deduplicated_or_capped"], 1)
        self.assertEqual(item["period"], "2026-12-22")
        self.assertEqual(result["watermark"], parent["watermark"])
        (ref,) = item["sources"]
        source = next(x for x in self.items(parent) if x["external_id"] == ref["external_id"])
        for key in ("source_revision", "source_url", "canonical_url", "external_id"):
            self.assertEqual(ref[key], source[key])
        self.assertEqual(
            item["entity"],
            "sha256:"
            + digest(
                "\n".join(
                    [
                        item["period"],
                        source["source_type"],
                        ref["source_id"],
                        source["source_name"],
                        source["platform"],
                    ]
                ).encode()
            ),
        )
        again = self.collect(DIGEST, [parent["job_id"]], 1)
        self.assertEqual(again["state"], "no_candidates")
        self.assertEqual(again["metrics"]["already_exists"], 1)
        self.assertFalse(again["verified"])

    def test_digest_empty_stale_and_unknown_sources(self):
        old = self.collect(COMMUNITY, [post()])
        self.collect(COMMUNITY, [dict(post(), title="Revised")], 1)
        self.assertEqual(self.collect(DIGEST, [old["job_id"]], 1)["state"], "no_candidates")
        self.assertEqual(self.collect(DIGEST, ["a" * 64], 2)["state"], "failed")
        self.assertFalse(self.collect(DIGEST, [], 3)["verified"])

    def test_input_rejections_and_rights(self):
        for day, (row, options) in enumerate(
            [
                (post(), {"provider_ok": False}),
                (post(), {"rights": "public"}),
                (dict(post(), canonical_url=""), {}),
                (post("unregistered"), {}),
                (post(content="full text"), {}),
                (dict(post(), source_url="file:///no"), {}),
                (dict(post(), language=""), {}),
                (post(), {"schema": "live"}),
            ]
        ):
            result = self.collect(COMMUNITY, [row], day, **options)
            self.assertTrue(result["received"] and result["integrity"])
            self.assertEqual(result["load"], "not_attempted")
            self.assertFalse(result["verified"])
        plan, payload = self.plan(COMMUNITY, [post()], 10)
        rejected = self.owner.run(plan, "dot", payload + b" ")
        self.assertFalse(rejected["integrity"])
        self.assertFalse(rejected["normalized"])

    def test_cross_actor_dedup_and_collision(self):
        plan, payload = self.plan(PACKAGE, [package()])
        first = self.owner.run(plan, "gemini", payload)
        second = self.owner.run(plan, "dot", payload)
        self.assertEqual(first, second)
        self.assertEqual(first["execution_id"][14], "7")
        with self.assertRaises(ValueError):
            self.owner.run(replace(plan, source_digest=digest(b"other")), "dot", b"other")
        with self.owner.db() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM actors").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT count(*) FROM delivery").fetchone()[0], 1)
        self.assertNotIn("metrics", self.owner.read(plan.key))
        self.assertNotIn("ExampleR", str(self.owner.read(plan.key, True)))

    def test_shared_07_10_owner_and_racing_duplicate(self):
        a, raw = self.plan(SOCIAL, [video()])
        waiting, release = threading.Event(), threading.Event()
        deliver = self.owner._deliver

        def slow(*args):
            waiting.set()
            release.wait(5)
            deliver(*args)

        with patch.object(self.owner, "_deliver", slow), ThreadPoolExecutor(1) as pool:
            future = pool.submit(self.owner.run, a, "dot", raw)
            self.assertTrue(waiting.wait(5))
            duplicate = self.owner.run(a, "gemini", raw)
            other, check = self.plan(AVAILABILITY, [video()])
            try:
                with self.assertRaises(Busy):
                    self.owner.run(other, "gemini", check)
            finally:
                release.set()
            self.assertEqual(duplicate["execution_id"], future.result()["execution_id"])

    def test_checkpoint_recovery_after_uncertain_outbox_and_lost_response(self):
        plan, raw = self.plan(PACKAGE, [package()])
        deliver = self.owner._deliver

        def pending(*args):
            deliver(*args)
            with self.owner.db() as db:
                db.execute("UPDATE delivery SET outbox='pending'")
            raise TimeoutError

        with patch.object(self.owner, "_deliver", pending):
            first = self.owner.run(plan, "dot", raw)
        self.assertEqual(first["state"], "reconcile_required")
        self.assertNotIn("verified_checkpoint", first)
        with self.assertRaises(Busy):
            self.collect(PACKAGE, [package()], 1)
        restarted = Owner(self.directory, self.binary)
        with patch.object(restarted, "_deliver", side_effect=AssertionError):
            self.assertEqual(restarted.run(plan, "gemini", raw), first)
            with restarted.db() as db:
                db.execute("UPDATE delivery SET outbox='clear', body=?", (b"wrong",))
            self.assertEqual(restarted.reconcile(plan)["reason"], "readback_mismatch")
            with restarted.db() as db:
                db.execute("UPDATE delivery SET body=(SELECT intent FROM runs), epoch=2")
            self.assertFalse(restarted.reconcile(plan)["verified"])
            with restarted.db() as db:
                db.execute("UPDATE delivery SET epoch=1")
            final = restarted.reconcile(plan)
        self.assertEqual(final["batch_id"], first["batch_id"])
        self.assertEqual(final["verified_checkpoint"], first["checkpoint"])
        self.assertFalse(final["eligible_for_7d"])

    def test_failure_or_missing_ack_never_promotes(self):
        def reject(info, intent):
            with self.owner.db() as db:
                db.execute(
                    "INSERT INTO delivery VALUES(?,?,?,'rejected','clear',NULL)",
                    (info["job_id"], info["epoch"], info["batch_id"]),
                )

        with patch.object(self.owner, "_deliver", reject):
            failure = self.collect(COMMUNITY, [post()])
        self.assertEqual(failure["load"], "rejected")
        self.assertFalse(self.collect(DIGEST, [failure["job_id"]])["verified"])
        with patch.object(self.owner, "_deliver", side_effect=TimeoutError):
            result = self.collect(COMMUNITY, [post()], 1)
        self.assertEqual(result["state"], "reconcile_required")
        self.assertFalse(result["verified"])
        self.assertNotIn("verified_checkpoint", result)

    def test_digest_rechecks_late_withdrawal_of_source_evidence(self):
        source = self.collect(COMMUNITY, [post()])
        deliver = self.owner._deliver

        def changed(*args):
            deliver(*args)
            with self.owner.db() as db:
                db.execute("UPDATE delivery SET outbox='unknown' WHERE id=?", (source["job_id"],))

        with patch.object(self.owner, "_deliver", changed):
            receipt = self.collect(DIGEST, [source["job_id"]])
        self.assertEqual(receipt["reason"], "parent_unconfirmed")
        self.assertFalse(receipt["verified"])

    def test_lineage_capture_to_layer_and_stale_translation_without_resupply(self):
        review = {"ja": {"revision": "a" * 64, "source_revision": "b" * 64, "validation": "verified"}}
        source = post(translations=review, native_uuid="019b0000-0000-7000-8000-000000000001")
        first = self.collect(COMMUNITY, [source])
        second = self.collect(COMMUNITY, [dict(post(), title="Updated R")], 1)
        (item,) = self.items(second)
        self.assertNotEqual(first["source_revision"], second["source_revision"])
        self.assertEqual(item["native_uuid"], source["native_uuid"])
        self.assertTrue(item["translation"]["reviews"]["ja"]["stale"])
        self.assertEqual(self.owner.read(second["job_id"], True)["checkpoint"], "L1")
        self.assertNotEqual(second["watermark"], second["source_observed_at"])
        self.assertNotEqual(second["watermark"], item["published_at"])
        self.assertEqual(second["seo"], "ineligible")
        self.assertEqual(second["cdn_candidate"], "blocked")
        self.assertIsNone(second["public_url"])

    def test_crash_after_intent_no_replay_or_false_readback(self):
        plan, payload = self.plan(COMMUNITY, [post()])
        with patch.object(self.owner, "_deliver", side_effect=InterruptedError):
            receipt = self.owner.run(plan, "dot", payload)
        with self.owner.db() as db:
            db.execute("UPDATE runs SET capture=?", (b"damaged",))
            db.execute(
                "INSERT INTO delivery SELECT id,epoch,?,'accepted','clear',intent FROM runs",
                (receipt["batch_id"],),
            )
        self.assertFalse(self.owner.reconcile(plan)["verified"])

    def test_pause_slot_policy_and_workflow_parity(self):
        self.assertEqual(len(SUPPORTED_LANGUAGES), 23)
        self.assertEqual(len(sources()), 45)
        self.assertEqual([k for service, k, _ in DEFERRED if service == "webr"][:5], list(JOBS))
        workflow = ROOT / ".github/workflows"
        for kind, job in JOBS.items():
            self.assertFalse(describe(kind)["enabled"] or describe(kind)["can_submit"])
            self.assertEqual(describe(kind)["schedule"], "paused")
            w = yaml.safe_load((workflow / f"r-project-{job.scope}.yml").read_bytes())
            self.assertTrue(set(w[True]).isdisjoint({"schedule", "workflow_run"}))
        workers = yaml.safe_load((workflow / "r-project-all.yml").read_bytes())["jobs"]["collect"]
        self.assertEqual(workers["timeout-minutes"] * 60, JOBS[PACKAGE].worker_seconds)
        self.assertIn(JOBS[SOCIAL].resource, workers["concurrency"]["group"])
        self.assertEqual(JOBS[SOCIAL].resource, JOBS[AVAILABILITY].resource)
        package_jobs = yaml.safe_load((workflow / "r-project-package.yml").read_bytes())["jobs"]
        expected = []
        for k, v in package_jobs.items():
            if k == "package_manual":
                continue
            step = v["with"]["r_package_job"]
            if "strategy" in v:
                self.assertEqual(v["strategy"]["max-parallel"], 1)
                expected.extend(f"{step}:{i}/4" for i in v["strategy"]["matrix"]["shard_index"])
            else:
                expected.append(step)
        self.assertEqual(tuple(expected), JOBS[PACKAGE].steps)
        plan, raw = self.plan(PACKAGE, [package()])
        with self.assertRaises(ValueError):
            replace(plan, slot=plan.slot + timedelta(minutes=1))
        with self.assertRaises(ValueError):
            self.owner.run(plan, "other", raw)
        self.clock += timedelta(minutes=30)
        with self.assertRaises(ValueError):
            self.owner.run(plan, "dot", raw)


if __name__ == "__main__":
    unittest.main()
