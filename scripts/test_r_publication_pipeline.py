"""Synthetic inputs only. Use the native document builders, isolated SQLite and captured HTML."""

import base64
import json
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

import yaml

from agent_jobs import operation_key
from collection_jobs import execution_id
from r_publication_candidates import (
    JOBS,
    TASK,
    Blocked,
    build,
    inspect_collection,
    sha,
    verify,
)
from r_publication_observer import Projection
from r_publication_pipeline import REPOSITORIES, Journal, goal7e_packet, identity
from r_publication_seo import PRIMARY, verify_pages, verify_withdrawal

ROOT = Path(__file__).resolve().parents[1]
OLD = "a" * 64
PIN = "a" * 40
AT = "2026-12-26T23:07:00+09:00"
FIRST = "2026-10-01T01:00:00Z"
END = "2026-12-27T01:00:00Z"
NATIVE = "2026-12-26 14:06:00.000001"
ROLLBACK = {
    "community": "30965757494bce40a651a392894a5f39f5ca9dbb",
    "packages": "1668195567716d4f9ce0c748196a37ce07fa9ca4",
    "contents": "688350cfe133710ffbd31d663d87f69e6614f8bd",
}


def pages(area, item, generation, origin=PRIMARY):
    test = origin == "https://testgo.web-r.org"
    entries, captures = [], {}
    links = {lang: PRIMARY + v["path"] for lang, v in item["editions"].items()}
    if len(links) > 1:
        links["x-default"] = links["ko"]
    else:
        links = {}
    link_tags = "".join(
        f'<link rel="alternate" href="{url}" hreflang="{lang}">' for lang, url in links.items()
    )
    for lang, edition in item["editions"].items():
        url = PRIMARY + edition["path"]
        title, desc = edition["title"], edition["description"]
        doc = {
            "@context": "https://schema.org",
            "inLanguage": lang,
            "url": url,
            "description": desc,
            "@type": "SoftwareSourceCode" if area == "packages" else "Article",
            "headline": title,
            "datePublished": item["first_published"],
            "dateModified": item["updated_at"],
        }
        robots = "noindex,nofollow" if test else "index,follow"
        html = f"""<html lang="{lang}"><head><title>{title}</title>
        <meta name="description" content="{desc}"><meta name="robots" content="{robots}">
        <meta name="viewport" content="width=device-width"><link rel="canonical" href="{url}">{link_tags}
        <meta property="og:type" content="{"website" if area == "packages" else "article"}"><meta property="og:url" content="{url}"><meta property="og:title" content="{title}">
        <meta property="og:description" content="{desc}">
        <script type="application/ld+json">{json.dumps(doc)}</script></head>
        <body><main>{edition["body"]}<img alt="plot" src="/image.png">
        <a href="{item["original_url"]}">Original</a><a href="/community/">Community</a></main></body></html>"""
        browser = dict(keyboard=True, overflow=False, errors=0, cold_ms=330, warm_ms=101, dom=html)
        captures[lang] = dict(
            content_id=item["id"],
            source_sha256=item["source_sha256"],
            revision=item["revision"],
            translation_revision=edition["revision"],
            url=origin + edition["path"],
            http=200,
            x_robots_tag="",
            generation_id=generation,
            html=html,
            html_sha256=sha(html.encode()),
            browsers={"desktop": browser, "mobile": dict(browser)},
        )
        if not test:
            entries.append(f"<url><loc>{url}</loc><lastmod>{item['updated_at']}</lastmod></url>")
    return dict(
        origin=origin,
        generation_id=generation,
        pages=captures,
        sitemap_http=200,
        robots_http=200,
        sitemap_generation=generation,
        robots="User-agent: *\nDisallow: /private/",
        sitemap="<urlset>" + "".join(entries) + "</urlset>",
    )


def fixture(area="community", parent=None, run="run-1", revision="v2", current=None, parent_receipt=None):
    parent = (
        parent
        or {"community": "r.digest", "packages": "r.package", "contents": "r.social", "admin": "r.community"}[
            area
        ]
    )
    uid = "ExamplePkg" if area == "packages" else "019e1127-f5d7-7304-a916-31914e58e1e8"
    source = "https://source.example/item"
    authority = dict(withdrawal_revision=0, account_authority_revision=5, category_authority_revision=6)
    item = dict(
        id=uid,
        source_id="example",
        external_id="original-7",
        original_language="ko",
        original_title="Source title",
        provider="Example",
        original_url=source,
        originals=[source],
        source_sha256=sha(b"original"),
        translation_revision="tr-2",
        first_published=FIRST,
        updated_at="2026-12-25T01:00:00Z",
        order=7,
        revision=revision,
        license="fixture",
        related=["read-1"],
        package_ids=["ExamplePkg"],
        attachments=["file"],
        images=["/image.png"],
        editions={},
        **authority,
    )
    for lang in ("ko", "en"):
        item["editions"][lang] = dict(
            title=lang + " title",
            description=lang + " description",
            revision="tr-" + lang,
            path=f"/{lang}/example/{uid}/",
            body=lang + " body " + revision,
            status="original" if lang == "ko" else "approved",
            source_sha256=item["source_sha256"],
            translation_revision="tr-2",
        )
    if area == "admin":
        item = dict(
            schema="web-r.admin-pipelines.snapshot.v1",
            language="ko",
            generated_at=FIRST,
            outputs={},
            warnings=[],
            pipelines=[{"key": "unrelated", "status": "success"}],
            recent_runs=[],
        )
    receipt = dict(
        schema="sg.r.followup.fixture.v1",
        workflow=JOBS[parent]["workflow"],
        job_id=sha([parent, run]),
        job_type=parent,
        environment="isolated",
        run_id=run,
        source_revision="c" * 64,
        revision="b" * 40,
        scope="example",
        layer="L2",
        outbox="clear",
        verified_checkpoint="offset-98",
        capture_id="capture-1",
        source_sha256=sha(b"original"),
        checkpoint="offset-98",
        source_id="example",
        external_id="original-7",
        generation=NATIVE,
        watermark="2026-12-26T14:03:00Z",
        source_observed_at="2026-12-26T14:04:00Z",
        verified_at="2026-12-26T14:05:00Z",
        valid_until=END,
        transform_revision="t1",
        completed=True,
        followup=True,
        integrity_verified=True,
        rights_verified=True,
        deduplicated=True,
        normalized=True,
        received=True,
        loaded=True,
        load_verified=True,
        load_receipt_sha256=sha(b"verified"),
        artifact_sha256=sha(item) if area != "admin" else sha(b"parent"),
        snapshot_needed=True,
        delivery_verified=True,
    )
    if parent_receipt:
        receipt = parent_receipt
        run = receipt["run_id"]
    head = current or dict(
        generation_id=OLD, generation="2026-12-24 10:06:00.000002", pin=PIN, serving_revision="6" * 40
    )
    epochs = {"testgo": "epoch-1", "www": "epoch-2"}
    read = dict(
        **head,
        id=uid,
        first_published=FIRST,
        order=7,
        item_sha256=sha(item),
        locale_parent=sha(b"parent"),
        authority=authority,
        authorized=True,
        withdrawn=False,
        valid_until=END,
        reader_epochs=epochs,
    )
    plan = dict(
        area=area,
        job_type=TASK[area],
        content_id=uid,
        source_revision=receipt["source_revision"],
        generator_revision="d" * 40,
        synthetic=True,
        environment="isolated",
        scope=receipt["scope"],
        parent_job_id=receipt["job_id"],
        run_id=run,
        receipt_sha256=sha(receipt),
        artifact_sha256=receipt["artifact_sha256"],
        generated_at=AT,
        generation=NATIVE,
        previous_good=head["generation_id"],
        previous_pin=head["pin"],
        serving_revision=head["serving_revision"],
        slot=AT,
        observed_at=AT,
        reader_epochs=dict(epochs),
        locale_parent=read["locale_parent"],
    )
    plan["trigger"] = dict(
        origin="synthetic-schedule",
        ref="refs/heads/main",
        attempt=1,
        slot=AT,
        workflow="r-project-community-publication.yml",
        environment="web-r-community-publication",
        repository="statground/Statground_Data_R-project",
        sha=plan["generator_revision"],
        cancelled=False,
        collect="skipped",
        cdn_export="skipped",
    )
    manifest, files = build(plan, receipt, item)
    generation = manifest["generation_id"]
    pin = "e" * 40
    approval = dict(
        scope=plan["job_type"],
        actor="fixture-owner",
        environment="isolated",
        item_sha256=sha(item),
        current_sha256=sha(read),
        trigger_sha256=sha(plan["trigger"]),
        operation_key=identity(plan),
        generation_id=generation,
        pin=pin,
        next_serving_revision="7" * 40,
        origin=PRIMARY,
        valid_from=FIRST,
        valid_until=END,
        budget_ms=900,
        rollback=ROLLBACK.get(area),
    )
    if area == "admin":
        evidence = dict(
            snapshot_sha256=sha(files["admin/pipelines/latest.json"]), previous_good=head["generation_id"]
        )
    else:
        responses = {
            path: dict(
                http=200,
                version=pin,
                mime="application/json",
                cache="public,max-age=3600",
                encoding="identity",
                transferred=len(body),
                body64=base64.b64encode(body).decode(),
            )
            for path, body in files.items()
        }
        evidence = dict(
            pin=pin,
            repository=REPOSITORIES[area],
            git={p: sha(b) for p, b in files.items()},
            responses=responses,
            consumer_pin=pin,
            reader_pin=pin,
            reader_generation=generation,
            served_generation=generation,
            native_generation=NATIVE,
            rollback=ROLLBACK[area],
            previous_pin=head["pin"],
            previous_good=head["generation_id"],
            fallback_verified=True,
            pages=pages(area, item, generation),
        )
    return dict(
        mode="simulate",
        plan=plan,
        item=item,
        receipt=receipt,
        approval=approval,
        current=read,
        evidence=evidence,
    )


class Pipeline(unittest.TestCase):
    def setUp(self):
        path = TemporaryDirectory()
        self.addCleanup(path.cleanup)
        self.path = path.name
        self.journal = Journal(self.path)

    def test_candidates_and_goal7e(self):
        for area in ("packages", "contents", "community"):
            req = fixture(area)
            manifest, files = build(req["plan"], req["receipt"], req["item"])
            reordered = json.loads(json.dumps(req, sort_keys=True))
            self.assertEqual(
                (manifest, files), build(reordered["plan"], reordered["receipt"], reordered["item"])
            )
            req["mode"] = "candidate"
            first = self.journal.run(req)
            self.assertEqual(first["state"], "candidate")
            self.assertEqual(self.journal.head(area)["generation_id"], OLD)
            self.assertEqual((manifest, files), self.journal.artifacts(first["job_id"]))
            req["mode"] = "simulate"
            with patch("r_publication_pipeline.build", side_effect=AssertionError("repeat export")):
                result = self.journal.run(req)
            self.assertEqual(result["execution_id"], first["execution_id"])
            self.assertEqual(UUID(result["execution_id"]).version, 7)
            self.assertFalse(result["published"])
            self.assertEqual(len(result["stages"]), 9)
            row = goal7e_packet(manifest, files, req["evidence"])["contracts"]["web-r-" + area]
            self.assertEqual(row["generation"], manifest["generation_id"])

    def test_receipt_and_lineage(self):
        for key, value, error in [
            ("job_type", "youtube.availability", "wrong_parent"),
            ("job_id", "06", "wrong_parent"),
            ("environment", "production", "parent_incomplete"),
            ("source_revision", "d" * 40, "source_revision"),
            ("followup", False, "parent_incomplete"),
            ("completed", False, "parent_incomplete"),
            ("checkpoint", "", "parent_incomplete"),
            ("valid_until", FIRST, "stale_parent"),
            ("generation", "different", "parent_identity"),
            ("scope", "other", "parent_identity"),
            ("artifact_sha256", "a" * 64, "artifact_mismatch"),
            ("capture_id", "other", "receipt_hash"),
            ("load_receipt_sha256", "", "artifact_mismatch"),
            *(
                (key, False, "parent_verification")
                for key in (
                    "received",
                    "normalized",
                    "loaded",
                    "load_verified",
                    "deduplicated",
                    "rights_verified",
                    "integrity_verified",
                )
            ),
        ]:
            with self.subTest(key=key):
                req = fixture()
                req["receipt"][key] = value
                with self.assertRaisesRegex(Blocked, error):
                    self.journal.run(req)

    def test_content_rights_and_schedule(self):
        for key, value, error in [
            ("serving_revision", "c" * 40, "serving_revision"),
            ("pin", "@latest", "consumer_pin"),
            ("generation_id", "0" * 64, "generation_conflict"),
            ("reader_epochs", {}, "qualified_reader_epoch_changed"),
            ("reason", "qualified_reader_epoch_changed", "qualified_reader_epoch_changed"),
            ("withdrawn", True, "withdrawal"),
            ("authorized", False, "rights"),
            ("order", 99, "order_changed"),
            ("item_sha256", "f" * 64, "manuscript_changed"),
            ("locale_parent", OLD, "parent_authority"),
        ]:
            with self.subTest(key=key):
                req = fixture()
                req["current"][key] = value
                req["approval"]["current_sha256"] = sha(req["current"])
                with self.assertRaisesRegex(Blocked, error):
                    self.journal.run(req)
        for origin in ("Dot", "Gemini", "workflow_dispatch", "push", "schedule", "clock"):
            req = fixture()
            req["plan"]["trigger"]["origin"] = origin
            req["approval"]["trigger_sha256"] = sha(req["plan"]["trigger"])
            with self.assertRaisesRegex(Blocked, "natural_schedule"):
                self.journal.run(req)
        for key, value, error in [
            ("actor", "Dot", "approval_missing"),
            ("scope", "r.cdn", "approval_missing"),
            ("valid_until", FIRST, "stale_approval"),
            ("item_sha256", OLD, "manuscript_changed"),
            ("generation_id", OLD, "approval_changed"),
            ("pin", "@main", "release_unapproved"),
        ]:
            req = fixture()
            req["approval"][key] = value
            with self.assertRaisesRegex(Blocked, error):
                self.journal.run(req)
        self.assertIsNone(self.journal.head("community"))

    def test_manuscript_editions(self):
        for key, value, error in [
            ("provider", "", "source_missing"),
            ("originals", [], "source_missing"),
            ("order", -1, "publication_order"),
            ("status", "pending", "translation_unapproved"),
            ("translation_revision", "old", "translation_unapproved"),
            ("source_sha256", OLD, "translation_unapproved"),
            ("title", "", "translation_missing"),
        ]:
            req = fixture()
            item = req["item"]
            (item if key in ("provider", "originals", "order") else item["editions"]["en"])[key] = value
            req["plan"]["artifact_sha256"] = req["receipt"]["artifact_sha256"] = sha(item)
            req["plan"]["receipt_sha256"] = sha(req["receipt"])
            with self.assertRaisesRegex(Blocked, error):
                self.journal.run(req)

    def test_manifest_and_delivery(self):
        req = fixture()
        m, f = build(req["plan"], req["receipt"], req["item"])
        path = next(iter(f))
        with self.assertRaisesRegex(Blocked, "manifest_bytes"):
            verify(m, {**f, path: b"bad"})
        with self.assertRaisesRegex(Blocked, "manifest_files"):
            verify(m, {})
        for key, value in (
            ("consumer_pin", PIN),
            ("reader_pin", "@main"),
            ("served_generation", OLD),
            ("native_generation", "bad"),
            ("git", {}),
            ("responses", {}),
            ("fallback_verified", False),
            ("previous_good", "2" * 64),
            ("rollback", PIN),
        ):
            bad = deepcopy(req)
            bad["evidence"][key] = value
            with self.assertRaises(Blocked):
                self.journal.run(bad)
        for key, value in (
            ("version", PIN),
            ("mime", "text/html"),
            ("cache", "no-store"),
            ("http", 404),
            ("body64", "AAAA"),
        ):
            bad = deepcopy(req)
            bad["evidence"]["responses"][path][key] = value
            with self.assertRaises(Blocked):
                self.journal.run(bad)
        self.assertIsNone(self.journal.head("community"))

    def test_lost_response_and_restart(self):
        for area, mode in (("community", "simulate"), ("contents", "candidate")):
            req = fixture(area)
            req["mode"] = mode
            result = self.journal.run(req, lose_response=True)
            self.assertEqual(result["state"], "reconcile_required")
            restarted = Journal(self.path)
            self.assertEqual(restarted.run(req), result)
            with self.assertRaisesRegex(Blocked, "reconcile_required"):
                restarted.run(fixture(area, run="run-2", revision="v3"))
            with self.assertRaisesRegex(Blocked, "unconfirmed"):
                restarted.reconcile(result["job_id"], {}, authorized=True)
            observed = restarted.head(area)
            if mode == "simulate":
                observed = dict(
                    generation_id=result["generation_id"],
                    generation=NATIVE,
                    pin="e" * 40,
                    serving_revision="7" * 40,
                )
            done = restarted.reconcile(result["job_id"], observed, authorized=True)
            self.assertEqual(done["state"], "simulated" if mode == "simulate" else "confirmed_unchanged")
            self.assertEqual(restarted.run(req), done)

    def test_parallel_and_rollback(self):
        req = fixture()
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: Journal(self.path).run(req), range(8)))
        self.assertEqual(len({r["execution_id"] for r in results}), 1)
        self.assertEqual(self.journal.run(fixture(run="new")), results[0])
        with self.assertRaisesRegex(Blocked, "generation_conflict"):
            self.journal.run(fixture(run="second", revision="v3"))
        key = results[0]["job_id"]
        head = self.journal.head("community")
        with self.assertRaisesRegex(Blocked, "rights_or_withdrawal"):
            self.journal.reconcile(key, head, authorized=False, rollback=True)
        self.journal.reconcile(key, head, authorized=True, rollback=True)
        self.assertEqual(self.journal.head("community")["generation_id"], OLD)
        self.assertEqual(self.journal.run(req)["state"], "rolled_back")

    def test_snapshots(self):
        for parent in ("r.package", "r.social", "r.community", "r.digest", "r.cdn"):
            with TemporaryDirectory() as directory:
                journal = Journal(directory)
                if parent == "r.cdn":
                    with self.assertRaisesRegex(Blocked, "cdn_unconfirmed"):
                        journal.run(fixture("admin", parent))
                    parent_request = fixture("contents")
                    parent_request["mode"] = "candidate"
                    candidate = journal.run(parent_request)
                    with self.assertRaisesRegex(Blocked, "cdn_unconfirmed"):
                        journal.snapshot_receipt(candidate["job_id"])
                    parent_request["mode"] = "simulate"
                    complete = journal.run(parent_request)
                    req = fixture(
                        "admin", parent, parent_receipt=journal.snapshot_receipt(complete["job_id"])
                    )
                else:
                    req = fixture("admin", parent)
                result = journal.run(req)
                self.assertEqual(journal.run(req), result)
                self.assertEqual(result["stages"][-1], "snapshot")
                _, files = journal.artifacts(result["job_id"])
                doc = json.loads(files["admin/pipelines/latest.json"])
                self.assertEqual(doc["summary"]["pipeline_count"], 2)
                self.assertEqual(doc["pipelines"][0]["key"], "unrelated")
                self.assertEqual(doc["recent_runs"][0]["receipt_sha256"], sha(req["receipt"]))
        for key, value in (
            ("job_type", "r.notebook"),
            ("job_type", "youtube.availability"),
            ("job_type", "r.publish"),
            ("job_type", "shopping.verify"),
            ("snapshot_needed", False),
            ("delivery_verified", False),
        ):
            req = fixture("admin", "r.cdn")
            req["receipt"][key] = value
            req["plan"]["receipt_sha256"] = sha(req["receipt"])
            with self.assertRaises(Blocked):
                self.journal.run(req)

    def test_seo(self):
        req = fixture()
        generation = req["approval"]["generation_id"]
        for host in ("https://web-r.org", "https://testgo.web-r.org", PRIMARY):
            capture = pages("community", req["item"], generation, host)
            verify_pages("community", req["item"], generation, capture, 900)
        for source, target in (
            ("ko body", "missing"),
            ("ko title", "other"),
            ('hreflang="en"', 'hreflang="uk"'),
            ("x-default", "ja"),
            ('rel="canonical"', 'rel="invalid"'),
            ("index,follow", "noindex"),
            ("og:description", "invalid"),
            ("https://source.example", "/"),
            ("Article", "Book"),
            ('alt="plot"', 'alt=""'),
            ("width=device-width", "wrong"),
            (FIRST, AT),
        ):
            with self.subTest(source=source):
                bad = deepcopy(capture)
                page = bad["pages"]["ko"]
                page["html"] = page["html"].replace(source, target)
                page["html_sha256"] = sha(page["html"].encode())
                with self.assertRaises(Blocked):
                    verify_pages("community", req["item"], generation, bad, 900)
        for key, value in (
            ("http", 404),
            ("generation_id", OLD),
            ("revision", "stale"),
            ("translation_revision", "stale"),
        ):
            bad = deepcopy(capture)
            bad["pages"]["ko"][key] = value
            with self.assertRaises(Blocked):
                verify_pages("community", req["item"], generation, bad, 900)
        capture["pages"]["ko"]["browsers"]["mobile"]["cold_ms"] = 9999
        with self.assertRaisesRegex(Blocked, "latency"):
            verify_pages("community", req["item"], generation, capture, 900)

    def test_removal_sitemap_and_robots(self):
        req = fixture()
        for key, value in (("robots", "User-agent: *\nDisallow: /"), ("sitemap", "<urlset/>")):
            bad = deepcopy(req)
            bad["evidence"]["pages"][key] = value
            with self.assertRaises(Blocked):
                self.journal.run(bad)
        url = PRIMARY + "/gone/"
        row = dict(http=410, url=url, body_absent=True, links_absent=True, sitemap="<urlset/>")
        verify_withdrawal(row, url)
        verify_withdrawal({**row, "http": 403}, url, private=True)
        with self.assertRaises(Blocked):
            verify_withdrawal({**row, "http": 200}, url, private=True)

    def test_mcp_and_pause(self):
        for name, task in [
            ("r-project-cdn", "r.cdn"),
            ("r-project-community-publication", "r.publish"),
            ("admin-pipeline-snapshot-finalize", "admin.snapshot"),
        ]:
            events = yaml.load(
                (ROOT / ".github/workflows" / (name + ".yml")).read_bytes(), Loader=yaml.BaseLoader
            )["on"]
            self.assertFalse({"schedule", "workflow_run"} & events.keys())
            self.assertEqual(JOBS[task]["schedule"], "paused")
            self.assertFalse(JOBS[task]["enabled"])
        result = self.journal.run(fixture())
        projection = Projection([result])
        key = result["job_id"]
        self.assertIsNone(projection.read(key, detail=False, permitted=lambda s, a: False))
        self.assertIsNone(projection.read(key, detail=True, permitted=lambda s, a: a == "read"))
        detail = projection.read(key, detail=True, permitted=lambda s, a: s == "webr")
        self.assertEqual(detail["verification"], "unconfirmed")
        self.assertNotIn("generation_id", detail)
        with self.assertRaises(ValueError):
            Projection([{**result, "published": True}])

    def test_goal7c_frozen_evidence_only(self):
        parent = "r.community"
        slot = "2026-12-26T12:51:00+09:00"
        key = operation_key(parent, "fixture", slot, "community", "isolated", PIN)
        row = dict(
            schema="sg.r.collection.receipt.v1",
            job_id=key,
            job_type=parent,
            workflow="08",
            scope="community",
            revision=PIN,
            source_revision=OLD,
            source_digest=OLD,
            lineage_hash=OLD,
            result_hash=OLD,
            mode="fixture",
            environment="isolated",
            authority="local_fixture_only",
            state="fixture_verified",
            received=True,
            integrity=True,
            normalized=True,
            verified=True,
            load="acknowledged",
            outbox="clear",
            checkpoint=OLD,
            verified_checkpoint=OLD,
            execution_id=execution_id(),
            receipt_id=execution_id(),
            capture_id=execution_id(),
            batch_id=execution_id(),
            scheduled_at=slot,
            source_observed_at=AT,
            watermark=FIRST,
            captured_at=AT,
            verified_at=AT,
            eligible_for_7d=False,
            eligible_for_19=False,
            layer="L1",
            generation=None,
            publication="blocked",
            promotion="fixture_only",
            cdn_candidate="blocked",
            owner_generation=None,
            served_generation=None,
        )
        self.assertEqual(inspect_collection(row, sha(row))["reason"], "fixture_not_eligible")
        for k, v in (
            ("eligible_for_7d", True),
            ("eligible_for_19", True),
            ("outbox", "unknown"),
            ("watermark", END),
        ):
            changed = {**row, k: v}
            with self.assertRaises(Blocked):
                inspect_collection(changed, sha(changed))

    def test_snapshot_stale_or_repeated_and_legacy_time(self):
        req = fixture("admin")
        item = req["item"]
        item["generated_at"] = "2026-12-20 09:00:00"
        build(req["plan"], req["receipt"], item)
        item["recent_runs"] = [{"key": "r_project_community", "run_id": "run-1"}]
        with self.assertRaisesRegex(Blocked, "snapshot_already_present"):
            build(req["plan"], req["receipt"], item)
        item["generated_at"] = END
        with self.assertRaisesRegex(Blocked, "snapshot_stale"):
            build(req["plan"], req["receipt"], item)

    def test_corrupt_journal_never_regenerates(self):
        req = fixture()
        result = self.journal.run(req)
        with self.journal.connect() as db:
            db.execute("UPDATE blobs SET body=X'01'")
        with self.assertRaisesRegex(Blocked, "manifest_bytes"):
            Journal(self.path).run(req)
        self.assertEqual(self.journal.head("community")["generation_id"], result["generation_id"])

    def test_eligibility_and_independent_failure_stages(self):
        for field, value in (
            ("layer", "L0"),
            ("outbox", "unknown"),
            ("verified_checkpoint", "wrong"),
            ("watermark", END),
            ("verified_at", END),
        ):
            req = fixture()
            req["receipt"][field] = value
            req["plan"]["receipt_sha256"] = sha(req["receipt"])
            with self.assertRaises(Blocked):
                self.journal.run(req)
        req = fixture()
        req["evidence"]["pages"]["sitemap_generation"] = OLD
        with self.assertRaisesRegex(Blocked, "seo_generation"):
            self.journal.run(req)
        req = fixture()
        req["receipt"]["generation"] = req["plan"]["generation"] = "not-a-native-generation"
        req["plan"]["receipt_sha256"] = sha(req["receipt"])
        with self.assertRaisesRegex(Blocked, "candidate_generation_failed"):
            self.journal.run(req)

    def test_cli(self):
        run = [
            sys.executable,
            "-B",
            str(ROOT / "scripts/r_publication_pipeline.py"),
            "--private-dir",
            self.path,
        ]
        preview = fixture()
        preview.pop("approval")
        preview["mode"] = "prepare"
        response = subprocess.run(run, input=json.dumps(preview), text=True, capture_output=True, check=True)
        self.assertEqual(len(json.loads(response.stdout)["stages"]), 4)
        self.assertIsNone(self.journal.head("community"))
        for area in ("packages", "contents", "community", "admin"):
            req = fixture(area)
            result = subprocess.run(run, input=json.dumps(req), text=True, capture_output=True, check=True)
            self.assertEqual(json.loads(result.stdout)["state"], "simulated")
        req["mode"] = "production"
        result = subprocess.run(run, input=json.dumps(req), text=True, capture_output=True)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout)["state"], "blocked")


if __name__ == "__main__":
    unittest.main()
