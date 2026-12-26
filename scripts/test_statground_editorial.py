"""Synthetic manuscripts, temporary owner state, and in-process MCP only."""

import asyncio
import importlib.util
import secrets
import ssl
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

if importlib.util.find_spec("mcp") is None:
    raise unittest.SkipTest("Install scripts/dot_test_mcp_requirements.txt for the editorial adapter")

import test_reader_oauth as oauth
from agent_jobs import Gateway
from editorial_evidence import Catalog, Draft, Invalid, economic_result
from owned_publication import Blocked, canonical, digest, signed_receipt, timestamp
from statground_editorial import KIND, SCHEMA, TRANSITIONS, Intake, Review, head
from test_agent_jobs import selected


def seal(item):
    item["sha256"] = digest(canonical({key: item[key] for key in ("draft", "catalog")}))
    return item


def translation(draft, catalog, parent=None):
    draft["translations"]["en"] = {
        "title": "Fixture",
        "summary": "Bounded sample",
        "body": "Observed {{result}}",
        "figure_title": "Table",
        "description": "Observed price",
        "parent": parent,
        "source_revision": Draft.model_validate(draft).source_revision(Catalog.model_validate(catalog)),
    }


def fixture():
    at = timestamp()
    today = at[:10]
    source = {
        "kind": "product",
        "title": "Fixture & sample",
        "provider": "kurly",
        "url": "https://source.example/item/",
        "language": "ko",
        "observed_at": at,
        "checked_at": at,
        "revision": "snapshot-v1",
        "license": "simulation",
        "rights": "test",
        "status": "verified",
    }
    entity = {
        "kind": "product",
        "canonical_id": "kurly:fixture-1",
        "source": "s",
        "option": "sample",
        "condition": "new",
        "shipping": "included",
    }
    claim = {
        "result_id": "observation",
        "value": "800",
        "unit": "price",
        "currency": "KRW",
        "start": today,
        "end": today,
        "sample": 3,
    }
    result = dict(
        **claim,
        source="s",
        dataset="shopping.observation",
        revision=source["revision"],
        run="fixture-run",
        method="min",
        mode="snapshot",
        scope="observed-sample",
        filters=["sample"],
        missing="exclude",
        exclusions=[],
        verified=True,
        proof="b" * 64,
        entity=entity["canonical_id"],
    )
    catalog = {
        "origin": "synthetic",
        "sources": {"s": source},
        "entities": {entity["canonical_id"]: entity},
        "results": {"observation": result},
        "assets": {},
        "related": {},
    }
    draft = {
        "service": "statground",
        "kind": "shopping",
        "key": "private-sample",
        "category": "retail",
        "tags": ["fixture"],
        "parent": None,
        "language": "ko",
        "targets": ["en"],
        "translations": {},
        "sources": ["s"],
        "entities": [deepcopy(entity)],
        "related": [],
        "assets": [],
        "claim": claim,
        "figure": "table",
        "original": {
            "title": "검증용",
            "summary": "합성 표본",
            "body": "관측값 {{result}}",
            "figure_title": "표본",
            "description": "관측 가격",
        },
    }
    translation(draft, catalog)
    return seal(
        {
            "schema": SCHEMA,
            "environment": "testgo",
            "author": "dot",
            "target": draft["key"],
            "draft": draft,
            "catalog": catalog,
        }
    )


class Owner(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.package = fixture()
        self.keys = {role: secrets.token_bytes(32) for role in ("reviewer", "verifier", "publisher")}

    def intake(self):
        return Intake(self.root, seal(self.package))

    def submit(self):
        item = self.intake()
        status = item.submit("dot")
        self.assertEqual(status["state"], "validated", status)
        return item.read(item.job_id, True)["editorial"]

    def transition(self, stage, item=None, key=None, actor=None):
        item = item or self.intake()
        job = item.jobs.get(item.job_id)
        receipt = signed_receipt(
            key or self.keys[TRANSITIONS[stage][0]],
            job,
            stage,
            {
                "environment": "testgo",
                "actor": actor or TRANSITIONS[stage][0],
                "revision": job["receipt"]["summary"]["revision"],
            },
        )
        return Review(item.jobs, self.keys).apply(receipt)["editorial"]

    def test_operator_runner_private_custody(self):
        def run(command, payload, *args):
            return subprocess.run(
                [sys.executable, str(Path(__file__).with_name("statground_editorial.py")), command, *args],
                input=canonical(payload),
                check=False,
                capture_output=True,
                timeout=15,
            )

        trial = run("check-selection", self.package)
        self.assertEqual(trial.returncode, 0, trial.stderr)
        self.assertIn(b'"disposable":true', trial.stdout)
        self.assertFalse((self.root / "jobs.sqlite3").exists())
        self.root = self.root / "private"
        summary = self.submit()
        item = self.intake()
        receipt = signed_receipt(
            self.keys["reviewer"],
            item.jobs.get(item.job_id),
            "approve",
            {"environment": "testgo", "revision": summary["revision"], "actor": "human"},
        )
        keys = self.root.parent / "roles.json"
        keys.write_bytes(canonical({k: v.hex() for k, v in self.keys.items()}))
        args = ["--owner", self.root, "--review-keys", keys]
        keys.chmod(0o644)
        self.assertNotEqual(run("decision", receipt, *args).returncode, 0)
        keys.chmod(0o600)
        applied = run("decision", receipt, *args)
        self.assertEqual(applied.returncode, 0, applied.stderr)
        self.assertIn(b'"approval":"approved"', applied.stdout)
        self.assertNotIn(self.keys["reviewer"].hex().encode(), applied.stdout + applied.stderr)

    def test_source_and_display_revisions_are_separate(self):
        first = self.submit()
        draft = self.package["draft"]
        draft["parent"] = first["revision"]
        draft["targets"].append("ja")
        second = self.submit()
        self.assertEqual(second["translations"], first["translations"])
        self.assertEqual(second["missing"], ["ja"])
        item = self.intake()
        self.assertEqual(item.read(item.job_id, True)["verification"], "unconfirmed")
        draft["parent"] = second["revision"]
        self.package["catalog"]["sources"]["s"]["title"] = "Changed"
        self.assertEqual(self.intake().submit("dot")["reason"], "stale_translation")

    def test_non_numeric_guide_notice_attachments_and_origins(self):
        catalog = self.package["catalog"]
        catalog["sources"]["s"].update(kind="notice", provider="statground")
        catalog["assets"] = {
            "figure": {"mime": "image/png", "sha256": "c" * 64, "checked": True, "source": "s"}
        }
        draft = self.package["draft"]
        draft.update(
            kind="notice",
            claim=None,
            entities=[],
            figure=None,
            targets=[],
            translations={},
            assets=["figure"],
            original={"title": "TEST", "summary": "Fixture", "body": "Synthetic notice"},
        )
        self.assertEqual(self.submit()["approval"], "pending")
        self.package["sha256"] = "0" * 64
        with self.assertRaisesRegex(Invalid, "unregistered_selection"):
            Intake(self.root, self.package)

    def test_duplicate_concurrency_restart_and_authority(self):
        item = self.intake()
        with self.assertRaises(Invalid):
            item.submit("reader")
        with ThreadPoolExecutor(max_workers=6) as pool:
            receipts = list(pool.map(item.submit, ["dot"] * 10))
        self.assertEqual(len({row["job_id"] for row in receipts}), 1)
        summary = self.submit()
        self.assertEqual(summary["approval"], "pending")
        for identifier in (
            summary["content_id"],
            summary["revision"],
            summary["translations"]["en"]["revision"],
        ):
            self.assertEqual(UUID(identifier).version, 7)
        with self.assertRaisesRegex(Invalid, "transition_denied"):
            self.transition("publish_shadow")
        with self.assertRaisesRegex(Invalid, "role_conflict"):
            self.transition("approve", actor="dot")
        with self.assertRaises(Blocked):
            self.transition("approve", key=self.keys["publisher"])
        self.assertEqual(self.submit(), summary)
        self.package["target"] = self.package["draft"]["key"] = "different"
        translation(self.package["draft"], self.package["catalog"])
        self.assertEqual(self.intake().submit("dot")["reason"], "duplicate_manuscript")

    def test_shadow_preview_withdraw_and_archive(self):
        self.submit()
        item = self.intake()
        self.transition("approve")
        result = self.transition("preview")
        self.assertEqual(result["preview"], "verified")
        for view in item.jobs.get(item.job_id)["receipt"]["views"].values():
            self.assertIn("noindex,nofollow", view)
            self.assertIn("Fixture &amp; sample", view)
            self.assertEqual(view.count("800 price KRW"), 2)
            self.assertNotIn("<script", view)
        sent = self.transition("publish_shadow")
        self.assertEqual(self.transition("publish_shadow"), sent)
        self.assertFalse(sent["production"])
        self.assertEqual(self.transition("withdraw")["publication"], "withdrawn")
        self.assertEqual(self.transition("archive")["editorial_state"], "archived")
        with self.assertRaises(Invalid):
            self.transition("publish_shadow")

    def test_revision_and_stale_translation(self):
        first = self.submit()
        original = self.intake()
        for step in ("approve", "preview", "publish_shadow"):
            self.transition(step)
        draft = self.package["draft"]
        draft["parent"] = first["revision"]
        draft["original"]["summary"] = "갱신된 표본"
        self.assertEqual(self.intake().submit("dot")["reason"], "stale_translation")
        draft["translations"] = {}
        second = self.submit()
        self.assertEqual(second["stale"], ["en"])
        self.assertEqual(second["available"], ["ko"])
        self.assertEqual(first["content_id"], second["content_id"])
        self.assertNotEqual(first["revision"], second["revision"])
        with self.assertRaisesRegex(Invalid, "translation_incomplete"):
            self.transition("approve")
        with closing(original.jobs.connect()) as db:
            self.assertEqual(head(db, "shadow:private-sample")[0], original.job_id)
        self.transition("request_changes")
        draft["parent"] = second["revision"]
        translation(draft, self.package["catalog"], first["translations"]["en"]["revision"])
        updated = self.submit()
        self.assertEqual(updated["stale"], [])
        self.assertNotEqual(updated["translations"], first["translations"])
        for step in ("approve", "preview", "publish_shadow"):
            self.transition(step)
        self.assertEqual(original.read(original.job_id, True)["editorial"]["publication"], "superseded")
        with self.assertRaises(Invalid):
            self.transition("withdraw", original)
        draft["original"]["body"] = "변경 {{result}}"
        translation(draft, self.package["catalog"])
        self.assertEqual(self.intake().submit("dot")["reason"], "revision_conflict")

    def test_negative_cases_persist_only_codes(self):
        cases = [
            ("draft.service", "webr", "wrong_service"),
            ("draft.kind", "arbitrary", "unsupported_type"),
            ("draft.language", "xx", "unsupported_language"),
            ("draft.sources", [], "missing_source"),
            ("draft.sources", ["no-such-item"], "unknown_source"),
            ("draft.claim", None, "missing_evidence"),
            ("draft.original.body", "가격 801", "numeric_mismatch"),
            ("draft.original.body", "역대 최저 {{result}}", "unsupported_price_claim"),
            ("draft.original.body", "가격 ８００ {{result}}", "numeric_mismatch"),
            ("draft.translations.en.body", "price 810", "numeric_mismatch"),
            ("draft.claim.value", "801", "value_mismatch"),
            ("draft.claim.sample", 4, "sample_mismatch"),
            ("draft.claim.currency", "USD", "currency_mismatch"),
            ("draft.claim.unit", "records", "unit_mismatch"),
            ("draft.claim.start", "2005-01-01", "start_mismatch"),
            ("draft.entities.0.canonical_id", "fake", "invalid_product"),
            ("catalog.sources.s.status", "unavailable", "source_unavailable"),
            ("catalog.sources.s.url", "https://source.example@localhost/", "invalid_source"),
            ("catalog.sources.s.url", "https://source.example/out/item", "invalid_source"),
            ("catalog.sources.s.rights", "unknown", "rights_unconfirmed"),
            ("catalog.results.observation.verified", False, "missing_evidence"),
            ("catalog.results.observation.revision", "unknown", "data_revision_mismatch"),
            ("draft.original.title", "<script>fake</script>", "invalid_schema"),
            ("draft.original.body", "https://internal/ {{result}}", "unsafe_text"),
            ("draft.extra", "/etc/input", "invalid_schema"),
            ("draft.assets", ["untrusted"], "invalid_asset"),
            ("draft.figure", "javascript", "invalid_schema"),
            ("draft.kind", "notice", "unverified_notice"),
        ]
        for path, value, code in cases:
            with self.subTest(path=path):
                self.package = fixture()
                row = self.package
                *keys, field = path.split(".")
                for key in keys:
                    row = row[int(key)] if key.isdigit() else row[key]
                row[field] = value
                item = self.intake()
                failed = item.submit("dot")
                self.assertEqual(failed.get("reason"), code, failed)
                self.assertEqual(self.intake().submit("dot"), failed)
                self.assertEqual(self.intake().read(item.job_id, True)["verification"], "failed")
                self.assertNotIn("package", item.jobs.get(item.job_id)["receipt"])

    def test_expired_and_environment(self):
        self.package["environment"] = "production"
        with self.assertRaises(Invalid):
            self.intake()
        self.package["environment"] = "testgo"
        self.package["catalog"]["origin"] = "reviewed"
        self.assertEqual(self.intake().submit("dot")["reason"], "invalid_source")
        self.package = fixture()
        old = (date.today() - timedelta(days=20)).isoformat()
        self.package["catalog"]["sources"]["s"]["observed_at"] = old + "T01:00:00Z"
        for record in (self.package["draft"]["claim"], self.package["catalog"]["results"]["observation"]):
            record.update(start=old, end=old)
        self.assertEqual(self.intake().submit("dot")["reason"], "stale_data")
        with self.assertRaises(Invalid):
            economic_result(b"{}", "KOR", "count")

    def test_book_course_distinct_languages_and_related_visibility(self):
        draft = self.package["draft"]
        catalog = self.package["catalog"]
        book = {
            "kind": "book",
            "canonical_id": "OL1M",
            "source": "book",
            "edition": "OL1M",
            "work": "OL1W",
            "language": "ja",
        }
        course = {"kind": "course", "canonical_id": "inflearn:fixture", "source": "course", "language": "en"}
        for row in (book, course):
            catalog["sources"][row["source"]] = {**catalog["sources"]["s"], "kind": row["kind"]}
            catalog["entities"][row["canonical_id"]] = row
        catalog["related"] = {
            "other": {
                "service": "webr",
                "kind": "notebook",
                "content_id": "demo",
                "url": "https://www.web-r.org/notebook/demo/",
                "visibility": "private",
                "checked_at": timestamp(),
            }
        }
        draft.update(
            sources=["book", "course"],
            entities=deepcopy([book, course]),
            claim=None,
            figure=None,
            related=["other"],
            targets=[],
            translations={},
            kind="education",
            original={"title": "검증", "summary": "합성", "body": "도서와 강의"},
        )
        draft["entities"][0]["edition"] = "OL2M"
        self.assertEqual(self.intake().submit("dot")["reason"], "invalid_book")
        draft["entities"][0] = book
        self.assertEqual(self.intake().submit("dot")["reason"], "related_unavailable")
        catalog["related"]["other"]["visibility"] = "public"
        self.assertEqual(self.submit()["available"], ["ko"])

    def test_generation_tamper_fails_closed(self):
        self.submit()
        self.transition("approve")
        self.transition("preview")
        item = self.intake()
        record = item.jobs.get(item.job_id)["receipt"]
        record["views"]["ko"] = "tampered"
        with closing(item.jobs.connect()) as db, db:
            db.execute("UPDATE jobs SET receipt=?", (canonical(record),))
        with self.assertRaisesRegex(Invalid, "generation_mismatch"):
            self.transition("publish_shadow")


class MCP(unittest.IsolatedAsyncioTestCase):
    setUp = oauth.OAuthTest.setUp
    app = oauth.OAuthTest.app
    session = oauth.OAuthTest.session
    params = oauth.OAuthTest.params
    authorize = oauth.OAuthTest.authorize
    resume_path = oauth.OAuthTest.resume_path
    exchange = oauth.OAuthTest.exchange
    rpc = oauth.OAuthTest.rpc
    invoke = oauth.OAuthTest.invoke

    async def test_authenticated_selection_and_observer(self):
        async with self.session(legacy=True):
            registration = (await self.http.post("/register", json={"redirect_uris": [oauth.DOT]})).json()
            cid = registration["client_id"]
            session = await self.exchange(
                await self.authorize(cid, oauth.DOT), client=cid, secret=registration["client_secret"]
            )
            dot = session["access_token"]
        self.test_ca = ssl.get_default_verify_paths().cafile
        if not self.test_ca:
            import certifi

            self.test_ca = certifi.where()
        self.cases["statground"] = selected("statground")
        self.owner["statground"] = {k: secrets.token_hex(32) for k in ("read", "submit")}
        self.config["profiles"][0]["services"] = {"statground": ["read", "evidence"]}
        self.config["profiles"].append(
            {
                "subject": "operator",
                "client_id": cid,
                "principal": "dot",
                "services": {"statground": ["read", "submit", "evidence"]},
            }
        )
        self.config["statground_editorial"] = {
            "selection": fixture(),
            "operator": cid,
            "reader": oauth.CLIENT,
        }

        async def submit(kind=KIND, **extra):
            return await self.rpc(
                dot, "tools/call", name="submit_job", arguments=dict(job_type=kind, **extra)
            )

        with patch.object(Gateway, "request", side_effect=AssertionError):
            async with self.session():
                self.token = (await self.exchange(await self.authorize()))["access_token"]
                definition = await self.invoke("get_job_definition", job_type=KIND)
                self.assertFalse(definition["can_submit"])
                self.assertEqual(len(definition["languages"]), 23)
                self.assertEqual(len(definition["content_types"]), 6)
                self.assertEqual({tool["name"] for tool in (await self.rpc(self.token))["tools"]}, oauth.READ)
                self.assertEqual(len((await self.rpc(dot))["tools"]), 14)
                job = definition["job_id"]
                self.assertEqual((await self.invoke("get_job_status", job_id=job))["state"], "unknown")
                await self.invoke("submit_job", True, job_type=KIND)
                self.assertTrue((await submit(sql="arbitrary"))["isError"])
                self.assertEqual((await submit("inflearn.refresh"))["structuredContent"]["state"], "blocked")
                submitted, observed = await asyncio.gather(
                    submit(), self.invoke("get_job_status", job_id=job)
                )
                self.assertIn(observed["state"], ("unknown", "validated"))
                self.assertEqual(submitted["structuredContent"]["job_id"], job)
                self.assertEqual((await submit())["structuredContent"]["job_id"], job)
                result = await self.invoke("validate_content", job_id=job)
                self.assertEqual(result["verification"], "passed")
                self.assertEqual(result["editorial"]["approval"], "pending")
                self.assertNotIn("검증용", str(result))
                self.assertEqual(
                    (await self.invoke("get_publication_status", service="statground"))["state"], "unknown"
                )
            async with self.session():
                self.assertEqual(await self.invoke("get_job_result", job_id=job), result)
            self.config["statground_editorial"]["reader"] = None
            async with self.session():
                self.assertEqual((await self.invoke("get_job_definition", job_type=KIND))["state"], "blocked")
                self.assertEqual((await self.invoke("get_job_status", job_id=job))["state"], "blocked")
                self.assertNotIn(KIND, str(await self.invoke("list_available_jobs")))
