import importlib.util
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

if importlib.util.find_spec("mcp") is None:
    raise unittest.SkipTest("Requires the MCP SDK")

from agent_jobs import Gateway
from agent_tools import StrictMCP, install
from collection_jobs import KST, Collections, Plan
from dot_test_mcp import Store
from mcp.server.fastmcp.exceptions import ToolError

KIND = "google_books.inbound"


class TestCollections(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        d = TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.store = Store(Path(d.name) / "journal")
        self.at = datetime(2026, 12, 26, 12, 11, tzinfo=KST)
        self.plan = Plan("enrich", self.at, "a" * 40, "b" * 64, frozenset({"dot", "gemini"}))
        self.gateway = Gateway({}, self.store, None)
        self.jobs = Collections(self.gateway.journal, {KIND: self.plan}, lambda: self.at)
        self.server = StrictMCP("fixture")
        install(self.server, self.gateway, {}, {}, collections=self.jobs)

    async def call(self, name, actor="gemini", rights=("read", "submit", "evidence"), **kw):
        with patch("agent_tools.caller", return_value=(actor, {"statground": rights})):
            result = await self.server.call_tool(name, kw)
            return result[1]

    async def test_tools(self):
        for kind in ("open_library.inbound", "inflearn.refresh"):
            self.assertEqual((await self.call("submit_job", job_type=kind))["reason"], "paused")
        self.assertEqual(
            (await self.call("submit_job", job_type=KIND, rights=["read"]))["reason"], "forbidden"
        )
        self.assertFalse((await self.call("get_job_definition", job_type=KIND, actor="other"))["can_submit"])
        with self.assertRaises(ToolError):
            await self.call("submit_job", job_type=KIND, url="https://example.org")
        first = await self.call("submit_job", job_type=KIND)
        jid = first["job_id"]
        self.assertEqual((await self.call("submit_job", "dot", job_type=KIND))["job_id"], jid)
        self.assertEqual(set(self.jobs.journal.get(jid)["actors"]), {"dot", "gemini"})

        def run(plan, execution, checkpoint, timeout):
            checkpoint("received", {"received": 1})
            self.assertEqual(self.jobs.read(jid)["state"], "running")
            self.assertEqual(self.jobs.submit(KIND, "dot")["job_id"], jid)
            return {
                "reason": "processed",
                "calls": 1,
                "received": 1,
                "loaded": 1,
                "verified": 1,
                "pending": 0,
                "secret": "x",
            }

        self.jobs.consume(jid, run)
        self.assertEqual((await self.call("get_job_status", job_id=jid))["state"], "test_verified")
        proof = await self.call("get_job_result", job_id=jid)
        self.assertEqual(proof["verification"], "passed")
        self.assertNotIn("secret", proof["metrics"])
        self.assertEqual((await self.call("get_job_result", rights=["read"], job_id=jid))["state"], "blocked")
        after = Collections(Gateway({}, self.store, None).journal)
        self.assertEqual(after.read(jid, True)["metrics"], proof["metrics"])
        self.assertEqual((await self.call("get_job_definition", job_type=KIND))["latest"]["job_id"], jid)
        self.assertEqual(
            (await self.call("get_pipeline_snapshot", rights=["read", "evidence", "snapshot"]))[
                "recent_runs"
            ][0]["job_id"],
            jid,
        )

    def test_timeout_replay(self):
        jid = self.jobs.submit(KIND, "dot")["job_id"]

        def lost(*args):
            raise TimeoutError

        row = self.jobs.consume(jid, lost)
        self.assertEqual(row["state"], "reconcile_required")
        self.assertEqual(self.jobs.consume(jid, lambda *_: self.fail()), row)
        self.at += timedelta(days=1)
        self.assertEqual(self.jobs.submit(KIND, "gemini")["reason"], "missed")
        other = Plan("single", self.at, "a" * 40, "e" * 64, self.plan.principals)
        self.jobs.plans[KIND] = other
        self.assertEqual(self.jobs.submit(KIND, "gemini")["reason"], "resource_busy")

    def test_changed_plan_same_slot(self):
        job = self.jobs.submit(KIND, "dot")
        result = self.jobs.consume(
            job["job_id"], lambda *_: {"received": 1, "calls": 1, "loaded": 0, "reason": "processed"}
        )
        self.assertEqual(result["verification"], "failed")
        self.jobs.plans[KIND] = Plan("single", self.at, "b" * 40, "e" * 64, self.plan.principals)
        self.assertEqual(self.jobs.submit(KIND, "gemini")["reason"], "slot_used")

    def test_missed_queue_and_worker_interruption(self):
        key = self.jobs.submit(KIND, "dot")["job_id"]
        self.at += timedelta(hours=2)
        self.assertEqual(self.jobs.consume(key, lambda *_: self.fail())["reason"], "missed")
        self.at = self.plan.slot + timedelta(days=1)
        self.jobs.plans[KIND] = Plan("single", self.at, "b" * 40, "e" * 64, self.plan.principals)
        other = self.jobs.submit(KIND, "dot")["job_id"]

        def interrupted(*args):
            raise SystemExit

        with self.assertRaises(SystemExit):
            self.jobs.consume(other, interrupted)
        self.assertEqual(self.jobs.consume(other, lambda *_: self.fail())["state"], "reconcile_required")

    async def test_readiness_snapshot(self):
        from agent_jobs import now

        jobs = Collections(
            self.gateway.journal,
            readiness={"observed_at": now(), "metrics": {"remaining_day": 10, "key": "secret"}},
        )
        self.server = StrictMCP("fixture")
        install(self.server, self.gateway, {}, {}, collections=jobs)
        row = await self.call("get_job_definition", job_type=KIND)
        self.assertEqual(row["inventory"], {"remaining_day": 10})
        self.assertFalse(row["can_submit"])
        self.assertNotIn("inventory", await self.call("get_job_definition", job_type=KIND, rights=["read"]))


class CollectionHTTP(unittest.IsolatedAsyncioTestCase):
    """Use the same isolated HTTP client and OAuth fixture as Goal 3."""

    import test_agent_jobs as base

    client = base.HTTPContract.client
    rpc = base.HTTPContract.rpc
    invoke = base.HTTPContract.invoke

    def setUp(self):
        import secrets

        import certifi

        self.base.HTTPContract.setUp(self)
        self.test_ca = certifi.where()
        self.cases["statground"] = self.base.selected("statground")
        self.credentials["statground"] = {k: secrets.token_hex(32) for k in ("submit", "read")}
        for profile in self.config["profiles"]:
            profile["services"]["statground"] = ["read", "submit", "evidence"]

    async def test_same_job_after_lost_reply_and_restart(self):
        import asyncio

        from jsonschema import validate

        at = datetime(2026, 12, 26, 12, 11, tzinfo=KST)
        plan = Plan("enrich", at, "a" * 40, "b" * 64, frozenset({"editor", "monitor"}))
        jobs = Collections(Gateway({}, Store(self.state), None).journal, {KIND: plan}, lambda: at)
        with patch("collection_jobs.Collections", return_value=jobs):
            async with self.client():
                tools = (await self.rpc("tools/list", {}, self.editor))["result"]["tools"]
                schemas = {tool["name"]: tool["outputSchema"] for tool in tools}
                a, b = await asyncio.gather(
                    self.invoke("submit_job", job_type=KIND),
                    self.invoke("submit_job", self.monitor, job_type=KIND),
                )
                self.assertEqual(a["job_id"], b["job_id"])
                validate(a, schemas["submit_job"])
                result = jobs.consume(
                    a["job_id"],
                    lambda *_: {
                        "received": 1,
                        "verified": 1,
                        "loaded": 1,
                        "pending": 0,
                        "calls": 1,
                        "reason": "processed",
                    },
                )
                self.assertEqual(result["verification"], "passed")
        async with self.client():
            self.assertEqual((await self.invoke("submit_job", job_type=KIND))["reason"], "paused")
            report = await self.invoke("get_job_result", job_id=a["job_id"])
            validate(report, schemas["get_job_result"])
            self.assertEqual(report["metrics"]["loaded"], 1)
            freshness = await self.invoke("get_data_freshness", service="statground")
            validate(freshness, schemas["get_data_freshness"])
            self.assertEqual(freshness["collections"][0]["job_id"], a["job_id"])
