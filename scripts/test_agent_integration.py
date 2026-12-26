"""One in-process issuer, disposable owner stores and no live workers."""

import asyncio
import hashlib
import importlib.util
import json
import secrets
import unittest
from datetime import datetime
from unittest.mock import patch

if importlib.util.find_spec("mcp") is None:
    raise unittest.SkipTest("Install the pinned TEST MCP dependencies")

import certifi
import jsonschema
import test_agent_jobs as base
import test_reader_oauth as oauth
import test_shopping_jobs as shopping
import test_statground_editorial as editorial
from agent_jobs import Gateway, Journal, project
from collection_jobs import KST, Collections, Plan
from dot_test_mcp import Store

BOOK = "google_books.inbound"
SHOP = "shopping.verify"
REVIEW = editorial.KIND


class Integrated(unittest.IsolatedAsyncioTestCase):
    setUp = oauth.OAuthTest.setUp
    app = oauth.OAuthTest.app
    session = oauth.OAuthTest.session
    params = oauth.OAuthTest.params
    authorize = oauth.OAuthTest.authorize
    resume_path = oauth.OAuthTest.resume_path
    exchange = oauth.OAuthTest.exchange
    rpc = oauth.OAuthTest.rpc

    async def connect(self):
        async with self.session(legacy=True):
            registration = (await self.http.post("/register", json={"redirect_uris": [oauth.DOT]})).json()
            cid = registration["client_id"]
            grant = await self.exchange(
                await self.authorize(cid, oauth.DOT), client=cid, secret=registration["client_secret"]
            )
            self.dot = grant["access_token"]
        self.test_ca = certifi.where()
        self.cases["statground"] = base.selected("statground")
        self.owner["statground"] = {k: secrets.token_hex(32) for k in ("read", "submit")}
        self.config["profiles"][0]["services"] = {"statground": ["read", "evidence"]}
        self.config["profiles"].append(
            {
                "subject": "operator",
                "client_id": cid,
                "principal": "dot",
                "services": {k: ["read", "submit"] for k in self.cases},
            }
        )
        async with self.session():
            self.observer = (await self.exchange(await self.authorize()))["access_token"]
        return cid

    async def tools(self, token):
        tools = (await self.rpc(token))["tools"]
        for tool in tools:
            for key in ("inputSchema", "outputSchema"):
                jsonschema.Draft202012Validator.check_schema(tool[key])
        result = {t["name"]: t for t in tools}
        self.assertEqual(len(tools), len(result))
        return result

    async def call(self, token, name, **args):
        response = await self.rpc(token, "tools/call", name=name, arguments=args)
        self.assertFalse(response.get("isError"), name)
        data = response["structuredContent"]
        jsonschema.Draft202012Validator(self.schemas[name]["outputSchema"]).validate(data)
        return data

    async def catalog(self, token):
        rows = (await self.call(token, "list_available_jobs"))["jobs"]
        by_kind = {r["job_type"]: r for r in rows}
        self.assertEqual(len(rows), len(by_kind))
        self.assertFalse(any(r["production"] for r in rows))
        self.assertTrue(all(r["schedule"] in ("paused", "excluded") for r in rows))
        return by_kind

    async def test_default_catalog_and_preexisting_receipt(self):
        await self.connect()
        case = self.cases["statground"]
        journal = Journal(Store(self.state))
        saved = project(case, base.receipt(case, runtime_probe_http=200), 200)
        journal.save(
            case["job_id"],
            "statground:testgo",
            {
                "state": "test_verified",
                "last_result": saved,
                "observed_at": "2026-12-25T00:00:00Z",
            },
        )
        before = journal.get(case["job_id"])
        async with self.session():
            self.schemas = await self.tools(self.dot)
            inputs = {name: t["inputSchema"] for name, t in self.schemas.items()}
            # Canonical input schemas from c95ac6b, with the pinned MCP SDK.
            raw = json.dumps(inputs, sort_keys=True, separators=(",", ":")).encode()
            self.assertEqual(
                hashlib.sha256(raw).hexdigest(),
                "253db5c4bfdc3e4a2c21b34721833d40ec4c3848f916d49155b90be16d215d7d",
            )
            self.assertEqual(len(inputs), 14)
            dot = await self.catalog(self.dot)
            self.assertEqual(len(dot), 21)
            self.assertEqual(
                {k for k, v in dot.items() if v["can_submit"]},
                {"runtime.verify", "community.review", "editorial.prepare"},
            )
            self.assertEqual(dot["shopping.exception"]["schedule"], "excluded")
            for kind in (
                "adpick.catalog",
                "gmarket.enrich",
                "inflearn.refresh",
                BOOK,
                "open_library.inbound",
            ):
                self.assertFalse(dot[kind]["enabled"])
                self.assertEqual((await self.call(self.dot, "submit_job", job_type=kind))["reason"], "paused")
            self.assertNotIn("collected.runtime", dot)
            self.assertNotIn("cdn.contract", dot)
            self.assertEqual((await self.call(self.dot, "get_pipeline_snapshot"))["state"], "blocked")
            self.assertEqual(set(await self.tools(self.observer)), oauth.READ)
            self.assertEqual(len(await self.catalog(self.observer)), 8)
            with patch.object(Gateway, "request", side_effect=AssertionError):
                result = await self.call(self.observer, "get_job_result", job_id=case["job_id"])
                self.assertEqual(result["verification"], "passed")
                self.assertEqual(result["evidence"]["runtime_probe_http"], 200)
            self.assertEqual(journal.get(case["job_id"]), before)

    async def test_combined_fixture_concurrency_visibility_and_restart(self):
        cid = await self.connect()
        # Extra capabilities exist only in this explicitly registered synthetic fixture.
        self.config["profiles"][1]["services"]["statground"].extend(["evidence", "snapshot"])
        self.config["shopping"] = shopping.pin(shopping.example())
        self.config["statground_editorial"] = {
            "selection": editorial.fixture(),
            "operator": cid,
            "reader": None,
        }
        at = datetime(2026, 12, 26, 12, 11, tzinfo=KST)
        plan = Plan("single", at, "c" * 40, "a" * 64, frozenset({"dot"}))
        intake = Collections(Journal(Store(self.state)), {BOOK: plan}, lambda: at)
        with (
            patch.object(Gateway, "request", side_effect=AssertionError),
            patch("collection_jobs.Collections", return_value=intake),
        ):
            async with self.session():
                self.schemas = await self.tools(self.dot)
                reader_tools = await self.tools(self.observer)
                self.assertNotIn(
                    "shopping_page", reader_tools["get_data_freshness"]["inputSchema"]["properties"]
                )
                observer = await self.catalog(self.observer)
                self.assertEqual(len(observer), 8)
                self.assertFalse(any(j["can_submit"] for j in observer.values()))
                self.assertNotIn(REVIEW, observer)
                self.assertNotIn(SHOP, observer)
                dot = await self.catalog(self.dot)
                self.assertEqual(len(dot), 23)
                self.assertEqual(dot[BOOK]["modes"], ["single", "enrich", "discover", "refresh"])
                for kind in (REVIEW, SHOP, BOOK):
                    self.assertTrue(dot[kind]["can_submit"])
                    invalid = await self.rpc(
                        self.dot,
                        "tools/call",
                        name="submit_job",
                        arguments={"job_type": kind, "environment": "production"},
                    )
                    self.assertTrue(invalid["isError"])
                kinds = [REVIEW, SHOP, BOOK]
                rows = await asyncio.gather(
                    *(self.call(self.dot, "submit_job", job_type=k) for k in kinds * 2)
                )
                ids = [row["job_id"] for row in rows]
                self.assertEqual(ids[:3], ids[3:])
                self.assertEqual(len(set(ids + [c["job_id"] for c in self.cases.values()])), 6)
                review, shop, book = ids[:3]
                self.assertEqual((review, shop), (dot[REVIEW]["job_id"], dot[SHOP]["job_id"]))
                self.assertEqual(rows[2]["state"], "queued")
                intake.consume(book, lambda *_: {"reason": "processed", "calls": 1, "received": 1})
        async with self.session():
            self.assertFalse((await self.catalog(self.dot))[BOOK]["can_submit"])
            for job_id in (shop, review):
                self.assertEqual(
                    (await self.call(self.observer, "get_job_result", job_id=job_id))["state"], "blocked"
                )
            self.assertEqual(
                (await self.call(self.observer, "get_job_result", job_id=book))["metrics"]["calls"], 1
            )
            fresh = await self.call(self.observer, "get_data_freshness", service="statground")
            self.assertNotIn("shopping", fresh)
            self.assertNotIn(
                "editorial_test",
                await self.call(self.observer, "get_publication_status", service="statground"),
            )
            fresh = await self.call(self.dot, "get_data_freshness", service="statground", shopping_page=1)
            self.assertFalse(fresh["shopping"]["deliveries"][0]["verified"])
            result = await self.call(self.dot, "get_publication_status", service="statground")
            self.assertEqual(result["state"], "unknown")
            self.assertEqual(result["editorial_test"]["job_id"], review)
            snapshot = await self.call(self.dot, "get_pipeline_snapshot")
            self.assertEqual({row["job_id"] for row in snapshot["recent_runs"]}, set(ids))
            self.assertEqual(len(snapshot["pipelines"]), 10)
