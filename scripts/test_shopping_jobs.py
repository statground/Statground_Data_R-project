"""Isolated checks exercise the same OAuth/Streamable HTTP handler as the existing jobs."""

import asyncio
import hashlib
import importlib.util
import secrets
import unittest
from copy import deepcopy

if importlib.util.find_spec("mcp") is None:
    raise unittest.SkipTest("Install the pinned TEST MCP dependencies")

import certifi
import jsonschema
import test_agent_jobs as base
from agent_jobs import Journal
from dot_test_mcp import Store
from owned_publication import canonical
from shopping_jobs import load_shopping

STAMP = "2025-12-24T11:25:00+09:00"


def pin(payload):
    return {"sha256": hashlib.sha256(canonical(payload)).hexdigest(), "payload": payload}


def example():
    mall = {
        "code": "abc",
        "name": "Sample",
        "state": "active",
        "at": STAMP,
        "basis": "directory_only",
        "directory": True,
        "samples": 0,
        "targeted": "unknown",
        "targeted_offers": None,
        "search_supported": None,
        "contract": "blocked",
        "stored": None,
        "last_success": None,
        "last_validated": None,
    }
    mall["class"] = "D"
    inventory = {
        "schema": "shopping.inventory.v1",
        "observed_at": STAMP,
        "planned": 1,
        "complete": False,
        "reported_publication": False,
        "queries": [],
        "malls": [mall],
    }
    fixture = {
        "schema": "shopping.fixture-receipt.v1",
        "job": "adpick.catalog",
        "mode": "catalog",
        "slot": STAMP,
        "run_id": "01923145-9876-7000-aaaa-000000000000",
        "input_sha256": "a" * 64,
        "raw_received": True,
        "outbox": True,
        "load_attempted": True,
        "load_verified": True,
        "aggregated": True,
        "public": False,
        "rows": 1,
        "duplicates": 0,
        "matches": 0,
        "uncertain": 1,
        "reason": "",
        "batch_sha256": "b" * 64,
        "readback_sha256": "b" * 64,
        "observed_at": STAMP,
    }
    delivery = {
        "job": "gmarket.enrich",
        "mode": "crawl",
        "observed_at": STAMP,
        "proof_sha256": "d" * 64,
        "run": "101",
        "received": True,
        "outbox_pending": None,
        "inserted": 4,
        "verified": False,
        "aggregated": False,
        "public_readback": None,
        "reason": "load_unconfirmed",
    }
    return {"inventory": inventory, "fixture": fixture, "deliveries": [delivery], "revision": "a" * 40}


class ShoppingHTTP(unittest.IsolatedAsyncioTestCase):
    client = base.HTTPContract.client
    rpc = base.HTTPContract.rpc
    invoke = base.HTTPContract.invoke

    def setUp(self):
        base.HTTPContract.setUp(self)
        self.test_ca = certifi.where()
        self.cases["statground"] = base.selected("statground")
        self.credentials["statground"] = {s: secrets.token_hex(32) for s in ("read", "submit")}
        self.config["shopping"] = pin(example())
        for profile in self.config["profiles"]:
            profile["services"]["statground"] = ["read", "evidence", "submit"]

    async def test_inventory_scope_and_actor_independent_verification(self):
        async with self.client():
            tools = (await self.rpc("tools/list", {}, self.editor))["result"]["tools"]
            self.assertEqual(len(tools), 14)
            schemas = {t["name"]: t["outputSchema"] for t in tools}
            jobs = await self.invoke("list_available_jobs")
            entry = next(row for row in jobs["jobs"] if row["job_type"] == "shopping.verify")
            self.assertTrue(entry["can_submit"])
            fresh = await self.invoke("get_data_freshness", service="statground")
            self.assertEqual(fresh["state"], "unknown")
            self.assertIsNone(fresh["shopping"]["malls"][0]["stored"])
            self.assertFalse(fresh["shopping"]["deliveries"][0]["verified"])
            original = fresh["shopping"]["deliveries"][0]["job_id"]
            history = await self.invoke("get_job_result", job_id=original)
            self.assertEqual(history["verification"], "unconfirmed")
            self.assertEqual(history["delivery"]["inserted"], 4)
            self.assertEqual((await self.invoke("get_job_status", job_id=original))["state"], "recorded")
            jsonschema.Draft202012Validator(schemas["get_job_result"]).validate(history)
            self.assertNotIn("shopping", await self.invoke("get_data_freshness", service="webr"))
            await self.invoke("get_data_freshness", service="statground", shopping_page=0, invalid=True)
            for kind, reason in (
                ("adpick.catalog", "paused"),
                ("gmarket.enrich", "paused"),
                ("shopping.exception", "excluded"),
            ):
                self.assertEqual((await self.invoke("submit_job", job_type=kind))["reason"], reason)
            await self.invoke("submit_job", job_type="shopping.verify", mode="crawl", invalid=True)
            a, b = await asyncio.gather(
                *(
                    self.invoke("submit_job", token=token, job_type="shopping.verify")
                    for token in (self.monitor, self.editor)
                )
            )
            self.assertEqual(a["job_id"], b["job_id"])
            self.assertEqual(a["job_id"], entry["job_id"])
        async with self.client():
            state = await self.invoke("get_job_status", job_id=a["job_id"])
            result = await self.invoke("get_job_result", job_id=a["job_id"])
            self.assertTrue(result["fixture"]["load_verified"])
            self.assertFalse(result["fixture"]["public"])
            self.assertEqual(result["verification"], "passed")
            for name, item in (
                ("get_data_freshness", fresh),
                ("list_available_jobs", jobs),
                ("get_job_status", state),
                ("get_job_result", result),
            ):
                jsonschema.Draft202012Validator(schemas[name]).validate(item)
        self.assertEqual(set(Journal(Store(self.state)).get(a["job_id"])["actors"]), {"monitor", "editor"})

    async def test_reject_wrong_ack_and_unprivileged_monitor(self):
        payload = example()
        payload["fixture"]["readback_sha256"] = "c" * 64
        self.config["shopping"] = pin(payload)
        self.config["profiles"][1]["services"]["statground"] = ["read"]
        async with self.client():
            item = await self.invoke("submit_job", job_type="shopping.verify")
            self.assertEqual(item["state"], "failed")
            self.assertEqual(
                (await self.invoke("get_job_result", job_id=item["job_id"]))["verification"], "failed"
            )
            for tool, fields in (
                ("get_data_freshness", {"service": "statground"}),
                ("submit_job", {"job_type": "shopping.verify"}),
                ("get_job_status", {"job_id": item["job_id"]}),
            ):
                self.assertEqual((await self.invoke(tool, token=self.monitor, **fields))["state"], "blocked")

    def test_owner_config_validation_and_pagination(self):
        data = example()
        mall = data["inventory"]["malls"][0]
        data["inventory"]["malls"] = [dict(mall, code=str(i)) for i in range(51)]
        parsed = load_shopping(pin(data))
        self.assertTrue(parsed.page(1)["more"])
        self.assertEqual(len(parsed.page(2)["malls"]), 1)
        self.assertIsNone(load_shopping(None))
        stale = pin(deepcopy(data))
        stale["payload"]["fixture"]["rows"] = 2
        with self.assertRaises(ValueError):
            load_shopping(stale)
        for path, key, value in (
            ("fixture", "public", True),
            ("inventory", "commission", 1),
            ("fixture", "job", "shopping.exception"),
            ("inventory", "complete", True),
        ):
            altered = deepcopy(data)
            altered[path][key] = value
            with self.assertRaises(ValueError):
                load_shopping(pin(altered))
        data["deliveries"][0]["aggregated"] = True
        with self.assertRaises(ValueError):
            load_shopping(pin(data))
