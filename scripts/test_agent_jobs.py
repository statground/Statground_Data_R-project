"""Isolated Streamable HTTP, ownership, recovery and paused workflow checks."""

import asyncio
import importlib.util
import secrets
import time
import unittest
from contextlib import asynccontextmanager
from copy import deepcopy
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from unittest.mock import patch

# The collection CI environment deliberately has no MCP runtime dependencies.
if importlib.util.find_spec("mcp") is None:
    raise unittest.SkipTest("Install scripts/dot_test_mcp_requirements.txt to exercise the MCP transport")

import httpx
import jsonschema
from agent_jobs import (
    DEFERRED,
    Busy,
    Gateway,
    Journal,
    identity,
    operation_key,
    project,
    qualifies,
)
from dot_test_mcp import (
    EXPECTED,
    RESOURCE_PATH,
    SCOPE,
    OAuth,
    Store,
    create_app,
    digest,
)
from mcp.shared.version import SUPPORTED_PROTOCOL_VERSIONS

ORIGIN = "https://owner.example"
RESOURCE = ORIGIN + RESOURCE_PATH


def selected(service):
    environment, job_type = EXPECTED[service]
    repo, slot = {
        "webr": ("web-r_contents", "18:30"),
        "mirtype": ("mirtype_contents", "09:00"),
        "statground": ("statground_go", "03:00"),
    }[service]
    body = {
        "schema": "owned-publication.request.v1",
        "app": service,
        "job_type": job_type,
        "target_environment": environment,
        "run_key": "2026-12-25T" + slot + ":00+09:00",
        "repository": "statground/" + repo,
        "commit_sha": "b" * 40,
        "idempotency_key": "fixed-one-off",
        "content_ids": ["statground-test-connectivity" if service == "statground" else "registered-article"],
    }
    return {"request": body, "job_id": identity(body)}


def receipt(case, state="test_verified", **fields):
    request = dict(case["request"])
    request.pop("idempotency_key")
    return {
        "job_id": case["job_id"],
        "request": request,
        "state": "queued",
        "checkpoint": "queued",
        "test": dict(state=state, checkpoint=state, receipt_available=True, **fields),
    }


class Contract(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.store = Store(self.root / "runtime.db")
        self.case = selected("webr")
        self.rows = {}
        self.posts = 0

    async def owner(self, service, submit):
        if submit:
            self.posts += 1
            self.rows[service] = receipt(selected(service), "queued")
            await asyncio.sleep(0.02)
            return 202, self.rows[service]
        return (200, self.rows[service]) if service in self.rows else (404, None)

    def gateway(self, owner=None):
        return Gateway({s: selected(s) for s in EXPECTED}, self.store, owner or self.owner)

    async def test_concurrent_handoff_retry_restart_success(self):
        first, second = self.gateway(), self.gateway()
        a, b = await asyncio.gather(first.request("webr", True, "editor"), second.request("webr", True, "monitor"))
        self.assertEqual(a["job_id"], b["job_id"])
        self.assertEqual(self.posts, 1)
        self.assertEqual(first.journal.get(a["job_id"])["actors"], ["editor", "monitor"])
        self.rows["webr"] = receipt(self.case, "validated")
        self.assertEqual((await second.request("webr", True, "monitor"))["state"], "validated")
        self.rows["webr"] = receipt(self.case)
        self.assertEqual((await self.gateway().request("webr", True, "editor"))["state"], "test_verified")
        self.assertEqual(self.posts, 1)
        row = self.gateway().journal.get(a["job_id"])
        self.assertEqual(row["actors"], ["editor", "monitor"])
        self.assertEqual(row["submitted_by"], "editor")

    async def test_lost_ack_reconciles_before_post(self):
        async def lost(service, submit):
            await self.owner(service, submit)
            raise TimeoutError("driver private message")

        first = await self.gateway(lost).request("webr", True, "editor")
        self.assertEqual(first["state"], "reconcile_required")
        self.assertNotIn("private", str(first))
        retry = await self.gateway().request("webr", True, "other")
        self.assertEqual((first["job_id"], self.posts), (retry["job_id"], 1))

    async def test_reading_same_owner_result_keeps_observation_across_restart(self):
        case = selected("statground")
        self.rows["statground"] = receipt(case, runtime_probe_http=200)
        gateway = self.gateway()
        with patch("agent_jobs.now", return_value="2026-12-24T17:35:15+00:00"):
            await gateway.request("statground", False, "editor")
        original = gateway.journal.get(case["job_id"])
        reopened = self.gateway()
        with patch.object(reopened.journal, "save", wraps=reopened.journal.save) as save:
            await reopened.request("statground", False, "editor")
            self.assertEqual(original, reopened.journal.get(case["job_id"]))
            save.assert_not_called()
        self.assertEqual(self.posts, 0)

    async def test_changed_owner_checkpoint_advances_observation_once(self):
        self.rows["webr"] = receipt(self.case, "queued")
        gateway = self.gateway()
        with patch("agent_jobs.now", return_value="2026-12-24T17:35:15+00:00"):
            await gateway.request("webr", False, "editor")
        self.rows["webr"] = receipt(self.case)
        with patch("agent_jobs.now", return_value="2026-12-24T17:36:15+00:00"):
            await gateway.request("webr", False, "editor")
        await gateway.request("webr", False, "editor")
        row = gateway.journal.get(self.case["job_id"])
        self.assertEqual(row["observed_at"], "2026-12-24T17:36:15+00:00")
        self.assertEqual([step["state"] for step in row["history"]], ["queued", "test_verified"])

    async def test_unconfirmed_intent_retries_only_after_absent_with_limit(self):
        async def unavailable(service, submit):
            if submit:
                self.posts += 1
                return 503, None
            return 404, None

        for _ in range(4):
            result = await self.gateway(unavailable).request("mirtype", True, "editor")
            self.assertEqual(result["state"], "reconcile_required")
        self.assertEqual(self.posts, 2)

    async def test_unavailable_read_cannot_claim_the_target(self):
        async def failing_read(service, submit):
            raise ConnectionError("private")

        await self.gateway(failing_read).request("webr", False, "observer")
        self.assertIsNone(self.gateway().journal.get(self.case["job_id"]))

    def test_cross_job_manifest_exclusion_and_modes(self):
        a, b = Journal(self.store), Journal(self.store)
        resource = "same-manifest"
        with a.guard(resource), self.assertRaises(Busy), b.guard(resource):
            self.fail()
        a.save("1", resource, {"state": "running"})
        with self.assertRaises(Busy):
            b.save("2", resource, {"state": "accepted"})
        a.save("1", resource, {"state": "test_verified"})
        b.save("2", resource, {"state": "accepted"})
        args = ("slot", [resource], "test", "revision")
        self.assertNotEqual(operation_key("cdn", "read", *args), operation_key("cdn", "write", *args))

    async def test_completed_process_with_failed_verification(self):
        from agent_jobs import snapshot

        gateway = self.gateway()
        self.rows["webr"] = receipt(
            self.case,
            "failed",
            reason="verification_failed",
            started_at="2026-01-01T01:00:00Z",
            ended_at="2026-01-01T01:02:00Z",
        )
        await gateway.request("webr", False, "editor")
        row = snapshot(gateway.jobs["community.review"], self.case, gateway.journal.get(self.case["job_id"]))
        self.assertEqual((row["execution"], row["verification"]), ("completed", "failed"))
        self.assertGreater(row["ended_at"], row["started_at"])
        self.assertFalse(row["stages"]["test_verified"])

    async def test_approval_and_failures(self):
        for state, reason in [
            ("blocked", "owner_selection_missing"),
            ("failed", "validation_failed"),
            ("failed", "unsafe driver error"),
            ("failed", "secret_string"),
        ]:
            self.rows["webr"] = receipt(self.case, state, reason=reason)
            result = await self.gateway().request("webr", False, "editor")
            self.assertEqual(result["state"], state)
            self.assertEqual(
                result["reason"], reason if reason.startswith(("owner", "validation")) else "owner_review_required"
            )

    def test_no_false_success_or_identity_substitution(self):
        for service in EXPECTED:
            case = selected(service)
            item = receipt(case)
            item["test"]["receipt_available"] = False
            self.assertEqual(project(case, item, 200)["state"], "reconcile_required")
            item["request"]["commit_sha"] = "f" * 40
            with self.assertRaises(ValueError):
                project(case, item, 200)
        case = selected("statground")
        self.assertEqual(project(case, receipt(case, runtime_probe_http=200), 201)["state"], "test_verified")

    def test_migration_barriers(self):
        self.assertEqual(len(DEFERRED), 20)
        for _, kind, stages in DEFERRED:
            full = dict.fromkeys(stages.split("+"), True)
            self.assertEqual(qualifies(kind, full), kind != "shopping.exception")
            self.assertFalse(qualifies(kind, {"http": 200, "exit": 0}))
            for stage in full:
                self.assertFalse(qualifies(kind, {**full, stage: False}))
        self.assertFalse(
            qualifies(
                "r.publish",
                {
                    "natural_schedule": True,
                    "qualified_reader": True,
                    "public": True,
                    "reason": "qualified_reader_epoch_changed",
                },
            )
        )


class HTTPContract(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.state = self.root / "private.sqlite3"
        self.cases = {s: selected(s) for s in ("webr", "mirtype")}
        self.credentials = {
            s: {"read": secrets.token_hex(32), "submit": secrets.token_hex(32)} for s in self.cases
        }
        self.config = {
            "cases": self.cases,
            "pairing": {
                key: {"sha256": secrets.token_hex(32), "expires_at": 0} for key in ("operator", "verification")
            },
        }
        self.config["observations"] = [
            {
                "observed_at": "2025-12-25T01:02:03Z",
                "service": "webr",
                "environment": "production",
                "check": "publication",
                "revision": "d" * 40,
                "proof_sha256": "c" * 64,
                "verdict": "pass",
            }
        ]
        self.config["profiles"] = [
            {
                "subject": "operator",
                "client_id": "connector",
                "principal": "editor",
                "services": {"webr": ["submit", "read", "snapshot", "evidence"], "mirtype": ["read", "submit"]},
            },
            {
                "subject": "observer",
                "client_id": "monitor",
                "principal": "monitor",
                "services": {"webr": ["read"]},
            },
        ]
        self.monitor = secrets.token_urlsafe(32)
        self.grants = {
            digest(self.monitor): {
                "resource": RESOURCE,
                "scopes": [SCOPE],
                "client_id": "monitor",
                "subject": "observer",
                "expires_at": int(time.time()) + 300,
            }
        }
        self.oauth = OAuth(Store(self.state), ORIGIN + "/dot-test-mcp", {})
        self.editor = self.oauth.issue("connector", "operator", "family", int(time.time()) + 300).access_token

    @asynccontextmanager
    async def client(self, upstream="http://127.0.0.1:1", legacy=False):
        config = dict(self.config)
        if legacy:
            del config["profiles"]
        app = create_app(
            ORIGIN,
            self.state,
            config,
            self.credentials,
            upstream=upstream,
            grants=None if legacy else self.grants,
            statground_ca=getattr(self, "test_ca", None),
        )
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url=ORIGIN,
                headers={"accept": "application/json, text/event-stream"},
            ) as client,
        ):
            self.client_http = client
            yield client

    async def rpc(self, method, params, token=None, status=200):
        headers = {"Authorization": "Bearer " + token} if token else {}
        response = await self.client_http.post(
            "/mcp", headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        )
        self.assertEqual(response.status_code, status, response.text[:300])
        return response.json()

    async def invoke(self, name, token=None, invalid=False, **arguments):
        doc = await self.rpc("tools/call", {"name": name, "arguments": arguments}, token or self.editor)
        result = doc["result"]
        self.assertEqual(result.get("isError", False), invalid, result)
        return result if invalid else result["structuredContent"]

    async def test_protocol_legacy_and_scopes(self):
        async with self.client(legacy=True):
            tools = (await self.rpc("tools/list", {}, self.editor))["result"]["tools"]
            self.assertEqual({t["name"] for t in tools}, {"submit_test_job", "get_test_job"})
        async with self.client():
            await self.rpc("tools/list", {}, status=401)
            await self.rpc("tools/list", {}, "invalid", 401)
            for version in SUPPORTED_PROTOCOL_VERSIONS:
                init = await self.rpc(
                    "initialize",
                    {
                        "protocolVersion": version,
                        "capabilities": {},
                        "clientInfo": {"name": "fixture", "version": "1"},
                    },
                    self.editor,
                )
                self.assertEqual(init["result"]["protocolVersion"], version)
            tools = (await self.rpc("tools/list", {}, self.editor))["result"]["tools"]
            self.assertEqual(len(tools), 14)
            for tool in tools:
                self.assertFalse(tool["inputSchema"]["additionalProperties"])
                for key in ("inputSchema", "outputSchema"):
                    jsonschema.Draft202012Validator.check_schema(tool[key])
            item = await self.invoke("get_job_definition", job_type="community.review")
            self.assertTrue(item["can_submit"])
            self.assertFalse(item["production"])
            for forbidden in ("shell", "sql", "path", "url", "agent_id", "environment", "script"):
                error = await self.invoke(
                    "submit_job", invalid=True, job_type="community.review", **{forbidden: "do-not-reflect-this"}
                )
                self.assertNotIn("do-not-reflect-this", str(error))
            await self.invoke("submit_job", invalid=True, job_type="DROP TABLE")
            for denied in ("community.publish", "unknown", "r.publish", "webr.runtime"):
                self.assertEqual((await self.invoke("submit_job", job_type=denied))["state"], "blocked")
            for name, args in [
                ("submit_test_job", {"service": "webr"}),
                ("submit_job", {"job_type": "community.review"}),
                ("get_pipeline_snapshot", {}),
                ("get_job_status", {"job_id": self.cases["mirtype"]["job_id"]}),
            ]:
                self.assertEqual((await self.invoke(name, self.monitor, **args))["state"], "blocked")
            listed = await self.invoke("list_available_jobs", self.monitor)
            self.assertTrue(listed["jobs"])
            self.assertTrue(all(j["service"] == "webr" and not j["can_submit"] for j in listed["jobs"]))
            self.assertEqual((await self.invoke("get_publication_status", service="webr"))["state"], "recorded")
            for name in ("check_service_health", "check_cdn_contract", "get_data_freshness"):
                self.assertEqual((await self.invoke(name, service="webr"))["state"], "unknown")
            result = await self.invoke(
                "submit_content", service="webr", content_ids=["wrong"], commit_sha="e" * 40
            )
            self.assertEqual(result["reason"], "unregistered_selection")
            self.assertEqual(
                (await self.invoke("submit_job", job_type="community.review"))["state"], "reconcile_required"
            )
            await self.invoke("submit_test_job", invalid=True, service="webr", sql="not a field")
            await self.invoke("get_job_status", invalid=True, job_id="wrong")
            await self.invoke("submit_job", invalid=True, job_type="r.publish", agent_id="operator")
            self.oauth.store.revoke_family("family")
            await self.rpc("tools/list", {}, self.editor, 401)

    async def test_exact_principal_and_reference_grant_expiry(self):
        token = self.oauth.issue("unknown", "operator", "someone", int(time.time()) + 240).access_token
        async with self.client():
            status = await self.invoke("submit_test_job", token, service="webr")
            self.assertEqual(status["reason"], "forbidden")
            self.assertEqual(await self.invoke("list_available_jobs", token), {"jobs": []})
        verifier = OAuth(self.oauth.store, ORIGIN + "/dot-test-mcp", {}, self.grants)
        await verifier.revoke_token(await verifier.load_access_token(self.monitor))
        async with self.client():
            await self.rpc("tools/list", {}, self.monitor, 401)
        self.grants[digest(self.monitor)]["expires_at"] = int(time.time()) - 1
        self.assertIsNone(await verifier.load_access_token(self.monitor))

    def test_untrusted_evidence_never_becomes_a_live_observation(self):
        for changes in (
            {"environment": "test"},
            {"observed_at": "2099-01-01T10:00:00Z"},
            {"proof_sha256": "invalid"},
            {"url": "https://example.org"},
        ):
            config = deepcopy(self.config)
            config["observations"][0].update(changes)
            with self.assertRaises(ValueError):
                create_app(ORIGIN, self.state, config, self.credentials)

    def test_reject_invalid_grant_and_case(self):
        for changes in (
            {"resource": RESOURCE + "/production"},
            {"scopes": ["publish"]},
            {"expires_at": int(time.time()) + 86400},
            {"subject": "operator"},
        ):
            grant = {**self.grants[digest(self.monitor)], **changes}
            with self.assertRaises(ValueError):
                create_app(ORIGIN, self.state, self.config, self.credentials, grants={digest(self.monitor): grant})
        for field in ("target_environment", "job_type", "commit_sha"):
            config = deepcopy(self.config)
            config["cases"]["mirtype"]["request"][field] = "production"
            with self.assertRaises(ValueError):
                create_app(ORIGIN, self.state, config, self.credentials)

    async def test_pinned_owner_ingress_and_relay(self):
        # Run with the existing independent owner release first on PYTHONPATH.
        try:
            from relay_dot_publication import observe, relay_request
        except ModuleNotFoundError as exc:
            if exc.name != "relay_dot_publication":
                raise
            self.skipTest("Supply the owner ingress release (e7a400d) on PYTHONPATH")
        from owned_publication import Credentials, Jobs, handler

        stores = {s: Jobs(self.root / s) for s in self.cases}
        server = ThreadingHTTPServer(
            ("127.0.0.1", 0), handler(None, Credentials({}, self.credentials, dot_only=True), stores)
        )
        thread = Thread(target=server.serve_forever)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        # A second authenticated principal is authorized for this fixture only.
        self.config["profiles"][1]["services"]["webr"].append("submit")
        async with self.client(f"http://127.0.0.1:{server.server_port}"):
            for service, case in self.cases.items():
                body, job = case["request"], case["job_id"]
                if service == "webr":
                    first, simultaneous = await asyncio.gather(
                        self.invoke("submit_test_job", service=service),
                        self.invoke("submit_job", self.monitor, job_type=body["job_type"]),
                    )
                    self.assertEqual(simultaneous["job_id"], job)
                else:
                    first = await self.invoke("submit_test_job", service=service)
                self.assertEqual((first["http_status"], first["job_id"]), (202, job))
                retry = await self.invoke(
                    "submit_content",
                    service=service,
                    commit_sha=body["commit_sha"],
                    content_ids=body["content_ids"],
                )
                self.assertEqual((retry["http_status"], retry["job_id"]), (200, job))
                queued = await self.invoke("get_test_job", service=service, job_id=job)
                self.assertEqual(queued["state"], "queued")
                ((key, original),) = stores[service].dot_relay_batch(service, 12)
                self.assertEqual(job, key)
                state = "test_verified" if service == "webr" else "blocked"
                summary = relay_request(
                    job,
                    original,
                    lambda request, state=state, service=service: {
                        "job_id": identity(request),
                        "state": state,
                        "checkpoint": "test_verified" if service == "webr" else "queued",
                        "reason": None if service == "webr" else "owner_selection_missing",
                        "receipt_available": service == "webr",
                    },
                )
                observe(stores, [[service, job, summary]])
                self.assertEqual((await self.invoke("get_job_status", job_id=job))["state"], state)
                result = await self.invoke("validate_content", job_id=job)
                self.assertEqual(result["verification"], "passed" if service == "webr" else "unconfirmed")
                self.assertEqual((await self.invoke("submit_job", job_type=body["job_type"]))["job_id"], job)
                self.assertEqual(stores[service].get(job)["state"], "queued")
            runs = (await self.invoke("get_pipeline_snapshot"))["recent_runs"]
            self.assertEqual(len(runs), 1)
            self.assertEqual(runs[0]["posts"], 1)
            self.assertEqual(set(runs[0]["actors"]), {"editor", "monitor"})
            self.assertIsNone(runs[0]["stages"]["production_visible"])


if __name__ == "__main__":
    unittest.main()
