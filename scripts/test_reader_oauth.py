"""Synthetic, offline OAuth and MCP regression checks. Never follow an external URL."""

import base64
import importlib.util
import json
import re
import secrets
import ssl
import subprocess
import sys
import time
import unittest
from contextlib import asynccontextmanager
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlencode, urlsplit

if importlib.util.find_spec("mcp") is None:
    raise unittest.SkipTest("Install scripts/dot_test_mcp_requirements.txt")

import httpx
import jsonschema
from agent_jobs import Gateway, Journal, project
from dot_test_mcp import ISSUER_PATH, SCOPE, Store, create_app, digest
from reader_oauth import READER
from test_agent_jobs import ORIGIN, RESOURCE, receipt, selected

# Fabricated path for an in-memory fixture only. Never use it as an approved URI.
CALLBACK = "https://oauth-redirect-test.googleusercontent.com/r/offline-fixture"
DOT = "https://chatgpt.com/connector_platform_oauth_redirect"
CLIENT = "sg-reader-offline-fixture"
ISSUER = ORIGIN + ISSUER_PATH
READ = {
    "get_test_job",
    "list_available_jobs",
    "get_job_definition",
    "get_job_result",
    "get_job_status",
    "validate_content",
    "get_publication_status",
    "check_service_health",
    "get_data_freshness",
    "check_cdn_contract",
}


class OAuthTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.state = self.root / "fixture.db"
        self.now = int(time.time())
        self.reader_pair, self.dot_pair = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
        self.verifier = secrets.token_urlsafe(48)
        self.challenge = base64.urlsafe_b64encode(sha256(self.verifier.encode()).digest()).decode().rstrip("=")
        self.cases = {s: selected(s) for s in ("webr", "mirtype")}
        self.owner = {s: {k: secrets.token_hex(32) for k in ("read", "submit")} for s in self.cases}
        self.reader = {
            "client_id": CLIENT,
            "client_secret": secrets.token_urlsafe(32),
            "pairing_sha256": digest(self.reader_pair),
            "expires_at": self.now + 300,
        }
        self.config = {
            "origin": ORIGIN,
            "cases": self.cases,
            "pairing": {
                "operator": {"sha256": digest(self.dot_pair), "expires_at": self.now + 300},
                "verification": {"sha256": secrets.token_hex(32), "expires_at": 0},
            },
            "profiles": [
                {
                    "subject": READER,
                    "principal": "test-observer",
                    "client_id": CLIENT,
                    "services": {"webr": ["read", "evidence"]},
                },
            ],
            "reader": {
                "client_id": CLIENT,
                "redirect_uri": CALLBACK,
                "token_endpoint_auth_method": "client_secret_post",
            },
            "observations": [
                {
                    "service": "webr",
                    "environment": env,
                    "observed_at": "2025-01-02T03:04:05Z",
                    "check": "health",
                    "verdict": "pass",
                    "revision": "a" * 40,
                    "proof_sha256": "b" * 64,
                }
                for env in ("production", "testgo")
            ],
        }

    def app(self, **opts):
        return create_app(
            ORIGIN,
            self.state,
            self.config,
            self.owner,
            reader_credential=self.reader,
            statground_ca=getattr(self, "test_ca", None),
            **opts,
        )

    @asynccontextmanager
    async def session(self, legacy=False):
        if legacy:
            config = {k: v for k, v in self.config.items() if k not in {"profiles", "reader"}}
            app = create_app(ORIGIN, self.state, config, self.owner)
        else:
            app = self.app()
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url=ORIGIN,
                headers={"accept": "application/json, text/event-stream"},
            ) as client,
        ):
            self.http = client
            yield

    def params(self, identifier=CLIENT, callback=CALLBACK):
        return {
            "client_id": identifier,
            "redirect_uri": callback,
            "response_type": "code",
            "scope": SCOPE,
            "resource": RESOURCE,
            "code_challenge": self.challenge,
            "code_challenge_method": "S256",
            "state": secrets.token_urlsafe(16),
        }

    async def authorize(self, identifier=CLIENT, callback=CALLBACK):
        params = self.params(identifier, callback)
        auth = await self.http.get("/authorize", params=params)
        self.assertEqual(auth.status_code, 302)
        location = auth.headers["location"]
        self.assertTrue(location.startswith(ISSUER + "/consent?request="))
        consent = location.removeprefix(ISSUER)
        page = await self.http.get(consent)
        self.assertEqual(page.status_code, 200)
        is_reader = identifier == CLIENT
        self.assertIn(urlsplit(callback).netloc, page.headers["content-security-policy"])
        self.assertEqual("읽기 전용" in page.text, is_reader)
        self.assertEqual("chatgpt.com" in page.headers["content-security-policy"], not is_reader)
        right, wrong = (self.reader_pair, self.dot_pair) if is_reader else (self.dot_pair, self.reader_pair)
        self.assertEqual((await self.http.post(consent, data={"code": wrong})).status_code, 403)
        approved = await self.http.post(consent, data={"code": right})
        self.assertEqual((await self.http.post(consent, data={"code": right})).status_code, 400)
        if is_reader:
            resume = self.resume_path(approved)
            self.assertNotIn(params["state"], approved.text)
            self.assertNotIn(callback, approved.text)
            self.assertNotIn(right, approved.text)
            self.assertEqual((await self.http.post(resume)).status_code, 400)
            self.assertEqual((await self.http.get(resume + "&resume=other")).status_code, 400)
            approved = await self.http.get(resume)
            self.assertEqual((await self.http.get(resume)).status_code, 400)
        self.assertEqual(approved.status_code, 303)
        redirect = approved.headers["location"]
        self.assertTrue(redirect.split("?")[0] == callback)
        values = parse_qs(urlsplit(redirect).query)
        self.assertTrue(values["state"] == [params["state"]])
        return {
            "grant_type": "authorization_code",
            "code": values["code"][0],
            "redirect_uri": callback,
            "code_verifier": self.verifier,
            "resource": RESOURCE,
        }

    def resume_path(self, response):
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertEqual(response.headers["referrer-policy"], "no-referrer")
        self.assertIn("form-action 'none'", response.headers["content-security-policy"])
        match = re.search(
            r'content="0;url=' + re.escape(ISSUER) + r'(/consent[?]resume=[a-zA-Z0-9_-]{43})"', response.text
        )
        self.assertIsNotNone(match)
        self.assertIn('href="' + ISSUER + match[1] + '"', response.text)
        return match[1]

    async def test_reader_intermediate_expires_without_issuing_code(self):
        async with self.session():
            auth = await self.http.get("/authorize", params=self.params())
            consent = auth.headers["location"].removeprefix(ISSUER)
            resume = self.resume_path(await self.http.post(consent, data={"code": self.reader_pair}))
            with patch("time.time", return_value=self.now + 65):
                self.assertEqual((await self.http.get(resume)).status_code, 400)
            with Store(self.state).connect() as db:
                self.assertEqual(
                    db.execute("SELECT count(*) FROM oauth_state WHERE kind LIKE '%-code'").fetchone()[0], 0
                )

    async def test_reader_exchange_checkpoints_exclude_inputs(self):
        async with self.session():
            with self.assertLogs("statground.reader", "INFO") as events:
                code = await self.authorize()
                await self.exchange({k: v for k, v in code.items() if k != "resource"}, status=400)
                await self.exchange(code, basic=True, status=401)
                grant = await self.exchange(code)
                await self.rpc(grant["access_token"])
            self.assertEqual(
                [r.getMessage() for r in events.records],
                [
                    "reader.callback",
                    "reader.exchange_requested",
                    "reader.missing_resource",
                    "reader.grant_rejected",
                    "reader.exchange_requested",
                    "reader.method_mismatch",
                    "reader.client_rejected",
                    "reader.exchange_requested",
                    "reader.exchanged",
                    "reader.tool_catalog",
                ],
            )

    async def exchange(self, data, *, client=CLIENT, secret=None, basic=False, path="/token", status=200):
        if secret is None:
            secret = self.reader["client_secret"]
        form = dict(data)
        opts = {}
        if basic:
            opts["auth"] = (client, secret)
        else:
            form.update(client_id=client, client_secret=secret)
        r = await self.http.post(path, data=form, **opts)
        self.assertEqual(r.status_code, status)
        if status != 200:
            self.assertFalse(secret and secret in r.text)
            return
        self.assertEqual(r.headers["cache-control"], "no-store")
        if path == "/token":
            self.assertEqual(r.json()["scope"], SCOPE)
            return r.json()

    async def rpc(self, token, method="tools/list", status=200, **params):
        r = await self.http.post(
            "/mcp",
            headers={"Authorization": "Bearer " + token},
            json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
        )
        self.assertEqual(r.status_code, status)
        if status == 200:
            return r.json()["result"]

    async def invoke(self, name, denied=False, **arguments):
        result = await self.rpc(self.token, "tools/call", name=name, arguments=arguments)
        self.assertEqual(result.get("isError", False), denied, name)
        return result if denied else result["structuredContent"]

    async def test_metadata_dot_dcr_and_both_principals(self):
        async with self.session(legacy=True):
            r = await self.http.get("/mcp")
            self.assertEqual(r.status_code, 401)
            metadata = "/.well-known/oauth-protected-resource" + ISSUER_PATH + "/mcp"
            self.assertIn(ORIGIN + metadata, r.headers["www-authenticate"])
            resource = (await self.http.get(metadata)).json()
            self.assertEqual((resource["resource"], resource["authorization_servers"]), (RESOURCE, [ISSUER]))
            auth = (await self.http.get("/.well-known/oauth-authorization-server")).json()
            self.assertEqual(auth["issuer"], ISSUER)
            for name, path in (
                ("authorization", "authorize"),
                ("token", "token"),
                ("registration", "register"),
                ("revocation", "revoke"),
            ):
                self.assertEqual(auth[name + "_endpoint"], ISSUER + "/" + path)
            self.assertEqual(auth["code_challenge_methods_supported"], ["S256"])
            self.assertEqual(auth["scopes_supported"], [SCOPE])
            for callback in (
                CALLBACK,
                DOT + "?extra=1",
                DOT.replace(".com/", ".com:443/"),
                DOT.replace(".com/", ".com/./"),
                "https://chatgpt.com.evil.example/connector_platform_oauth_redirect",
            ):
                self.assertEqual(
                    (await self.http.post("/register", json={"redirect_uris": [callback]})).status_code, 400
                )
            allowed = "https://chatgpt.com/connector/oauth/isolated_fixture"
            self.assertEqual(
                (
                    await self.http.post(
                        "/register", json={"redirect_uris": [allowed], "token_endpoint_auth_method": "none"}
                    )
                ).status_code,
                201,
            )
            dot = (await self.http.post("/register", json={"redirect_uris": [DOT]})).json()
            cid, secret = dot["client_id"], dot["client_secret"]
            self.assertNotEqual(cid, CLIENT)
            data = await self.authorize(cid, DOT)
            data.pop("resource")  # Existing Dot exchange permits omission only here.
            session = await self.exchange(data, client=cid, secret=secret)
            legacy = session["access_token"]
            self.assertEqual(len((await self.rpc(legacy))["tools"]), 2)
        self.config["profiles"].append(
            {
                "subject": "operator",
                "client_id": cid,
                "principal": "dot",
                "services": {"mirtype": ["read", "submit"]},
            }
        )
        async with self.session():
            code = await self.authorize()
            await self.exchange(code, client=cid, secret=secret, status=400)
            self.token = (await self.exchange(code))["access_token"]
            self.assertEqual({t["name"] for t in (await self.rpc(self.token))["tools"]}, READ)
            # Warm the SDK tool cache under Dot before a forbidden reader call.
            self.assertEqual(len((await self.rpc(legacy))["tools"]), 14)
            await self.invoke("submit_job", True, job_type="editorial.prepare")
            renewed = await self.exchange(
                {"grant_type": "refresh_token", "refresh_token": session["refresh_token"]},
                client=cid,
                secret=secret,
            )
            job = await self.rpc(
                renewed["access_token"],
                "tools/call",
                name="get_job_definition",
                arguments={"job_type": "editorial.prepare"},
            )
            self.assertTrue(job["structuredContent"]["can_submit"])
        async with self.session(legacy=True):
            await self.rpc(self.token, status=401)
            self.assertEqual(len((await self.rpc(legacy))["tools"]), 2)

    async def test_exact_callback_pkce_credentials_and_audience(self):
        async with self.session():
            for field, value in [
                ("redirect_uri", uri)
                for uri in (
                    DOT,
                    CALLBACK + "/",
                    CALLBACK + "?q",
                    CALLBACK + "#x",
                    CALLBACK.replace("/r/", "/r/./"),
                    CALLBACK.replace(".com/", ".com:443/"),
                    CALLBACK + "*",
                    "",
                )
            ] + [
                ("resource", RESOURCE + "/"),
                ("scope", "publish"),
                ("code_challenge_method", "plain"),
                ("code_challenge", "short"),
                ("state", ""),
            ]:
                params = {**self.params(), field: value}
                for response in (
                    await self.http.get("/authorize", params=params),
                    await self.http.post("/authorize", data=params),
                ):
                    self.assertEqual(response.status_code, 400)
                    self.assertNotIn("location", response.headers)
            duplicate = urlencode(self.params()) + "&redirect_uri=" + CALLBACK
            self.assertEqual((await self.http.get("/authorize?" + duplicate)).status_code, 400)
            code = await self.authorize()
            await self.exchange(code, secret=secrets.token_urlsafe(32), status=401)
            await self.exchange(code, basic=True, status=401)
            await self.exchange(code, client="unknown", status=400)
            await self.exchange({**code, "redirect_uri": DOT}, client="unknown", status=401)
            await self.exchange({k: v for k, v in code.items() if k != "resource"}, status=400)
            for delta in [
                {"resource": ORIGIN},
                {"code_verifier": secrets.token_urlsafe(48)},
                {"redirect_uri": DOT},
                {"redirect_uri": CALLBACK.replace("/r/", "/r/./")},
                {"scope": "publish"},
            ]:
                await self.exchange({**code, **delta}, status=400)
            token = await self.exchange(code)
            await self.exchange(code, status=400)
            await self.rpc(secrets.token_urlsafe(32), status=401)
            await self.rpc(token["refresh_token"], status=401)
            await self.rpc(token["access_token"])
            # Same database with a different issuer must not accept these grants.
            with patch("test_reader_oauth.ORIGIN", "https://other.example"):
                async with self.session():
                    await self.rpc(token["access_token"], status=401)

    async def test_basic_rotation_expiry_reauthorization_and_revocation(self):
        self.config["reader"]["token_endpoint_auth_method"] = "client_secret_basic"
        async with self.session():
            code = await self.authorize()
            await self.exchange(code, status=401)
            grant = await self.exchange(code, basic=True)
            access = grant["access_token"]
            renew = {"grant_type": "refresh_token", "refresh_token": grant["refresh_token"], "resource": RESOURCE}
            await self.exchange({**renew, "scope": "publish"}, basic=True, status=400)
            await self.exchange({**renew, "resource": ISSUER}, basic=True, status=400)
            with patch("time.time", return_value=self.now + 3700):
                await self.rpc(access, status=401)
                new = await self.exchange(renew, basic=True)
                await self.exchange(renew, basic=True, status=400)
                self.assertTrue(new["refresh_token"] != grant["refresh_token"])
                await self.rpc(new["access_token"])
            renew["refresh_token"] = new["refresh_token"]
            with patch("time.time", return_value=self.now + 86500):
                await self.exchange(renew, basic=True, status=400)
                await self.rpc(new["access_token"], status=401)
        # Reissue only the fixture pairing, retaining the same registered client and state.
        self.reader_pair = secrets.token_urlsafe(32)
        self.reader["pairing_sha256"] = digest(self.reader_pair)
        self.reader["expires_at"] = self.now + 87000
        async with self.session():
            with patch("time.time", return_value=self.now + 86501):
                fresh = await self.exchange(await self.authorize(), basic=True)
                await self.rpc(fresh["access_token"])
                await self.exchange({"token": fresh["refresh_token"]}, path="/revoke", basic=True)
                await self.rpc(fresh["access_token"], status=401)
                await self.exchange({**renew, "refresh_token": fresh["refresh_token"]}, basic=True, status=400)

    async def test_stored_results_no_owner_request_or_job_mutation(self):
        journal = Journal(Store(self.state))
        case = self.cases["webr"]
        job = case["job_id"]
        async with self.session():
            grant = await self.exchange(await self.authorize())
            self.token = grant["access_token"]
            init = await self.rpc(
                self.token,
                "initialize",
                protocolVersion="2025-11-25",
                capabilities={},
                clientInfo={"name": "offline-fixture", "version": "1"},
            )
            self.assertEqual(init["protocolVersion"], "2025-11-25")
            listing = (await self.rpc(self.token))["tools"]
            self.assertEqual({t["name"] for t in listing}, READ)
            for tool in listing:
                self.assertTrue(tool["annotations"]["readOnlyHint"])
                for k in ("inputSchema", "outputSchema"):
                    jsonschema.Draft202012Validator.check_schema(tool[k])
            self.assertEqual((await self.invoke("get_job_result", job_id=job))["state"], "unknown")
            self.assertIsNone(journal.get(job))
        recorded = project(case, receipt(case), 200)
        journal.record_actor(job, "original")
        observed = "2025-12-25T11:00:00+00:00"
        journal.save(
            job, "webr:testgo", {"state": "test_verified", "last_result": recorded, "observed_at": observed}
        )
        before = self.state.read_bytes()
        async with self.session():
            with patch.object(Gateway, "request", side_effect=AssertionError) as request:
                jobs = (await self.invoke("list_available_jobs"))["jobs"]
                self.assertTrue(jobs)
                self.assertTrue(all(j["service"] == "webr" and not j["can_submit"] for j in jobs))
                self.assertFalse((await self.invoke("get_job_definition", job_type="r.publish"))["enabled"])
                self.assertEqual(
                    (await self.invoke("get_job_definition", job_type="editorial.prepare"))["state"], "blocked"
                )
                for name in ("get_test_job", "get_job_status", "get_job_result", "validate_content"):
                    args = {"service": "webr"} if name == "get_test_job" else {}
                    status = await self.invoke(name, job_id=job, **args)
                    self.assertEqual((status["state"], status["observed_at"]), ("test_verified", observed))
                    if name in {"validate_content", "get_job_result"}:
                        self.assertEqual(status["verification"], "passed")
                    other = {"service": "mirtype"} if args else {}
                    self.assertEqual(
                        (await self.invoke(name, job_id=self.cases["mirtype"]["job_id"], **other))["state"],
                        "blocked",
                    )
                health = await self.invoke("check_service_health", service="webr")
                self.assertEqual([e["environment"] for e in health["observations"]], ["testgo"])
                for name in ("get_publication_status", "check_cdn_contract", "get_data_freshness"):
                    self.assertEqual((await self.invoke(name, service="webr"))["state"], "unknown")
                    self.assertEqual((await self.invoke(name, service="mirtype"))["state"], "blocked")
                for name, args in [
                    ("submit_test_job", {"service": "webr"}),
                    ("submit_job", {"job_type": "r.publish"}),
                    ("submit_job", {"job_type": "community.review"}),
                    ("get_pipeline_snapshot", {}),
                    (
                        "submit_content",
                        {"service": "webr", "commit_sha": "b" * 40, "content_ids": ["registered-article"]},
                    ),
                    ("list_available_jobs", {"agent_id": "dot"}),
                ]:
                    await self.invoke(name, True, **args)
                request.assert_not_called()
        self.assertTrue(before == self.state.read_bytes())
        self.assertTrue(self.reader["client_secret"].encode() not in before)
        self.assertEqual(journal.get(job)["actors"], ["original"])
        self.config["profiles"][0]["services"]["webr"] = ["read"]
        async with self.session():
            await self.rpc(self.token, status=401)
        self.reader_pair = secrets.token_urlsafe(32)
        self.reader["pairing_sha256"] = digest(self.reader_pair)
        async with self.session():
            self.token = (await self.exchange(await self.authorize()))["access_token"]
            self.assertEqual((await self.invoke("check_service_health", service="webr"))["state"], "blocked")

            self.assertEqual((await self.invoke("get_job_result", job_id=job))["state"], "blocked")
            self.assertEqual((await self.invoke("validate_content", job_id=job))["state"], "blocked")
            self.assertEqual((await self.invoke("get_job_status", job_id=job))["observed_at"], observed)

    async def test_bound_observations_keep_source_time_and_never_revive_a_pass(self):
        saved = self.config["observations"][1]
        key = ("webr", "health", "testgo")
        read = Mock(return_value={key: dict(saved, verdict="unknown")})
        with patch.object(self, "app", return_value=self.app(recorded_runtime=read)):
            async with self.session():
                self.token = (await self.exchange(await self.authorize()))["access_token"]
                for _ in range(2):
                    result = await self.invoke("check_service_health", service="webr")
                    self.assertEqual(result["observations"], [dict(saved, verdict="unknown")])
                read.assert_called_with("webr", "health", True)
                for bad in (
                    {key: None},
                    {key: dict(saved, environment="production")},
                    {key: dict(saved, service="mirtype")},
                    {key: dict(saved, observed_at="2099-12-25T00:00:00Z")},
                    {key: dict(saved, extra="hidden")},
                    {("platform", "health", "testgo"): saved},
                ):
                    read.return_value = bad
                    result = await self.invoke("check_service_health", service="webr")
                    self.assertEqual((result["state"], result["observations"]), ("unknown", []))
                read.side_effect = OSError("private journal")
                self.assertEqual((await self.invoke("check_service_health", service="webr"))["state"], "unknown")
                read.reset_mock()
                await self.invoke("get_data_freshness", service="webr")
                await self.invoke("get_publication_status", service="webr")
                await self.invoke("check_service_health", service="mirtype")
                await self.invoke("check_cdn_contract", True, service="platform")
                read.assert_not_called()

    async def test_statground_only_does_not_start_runtime_check(self):
        # Parse a local CA file to exercise config wiring. No TLS connection is made.
        self.test_ca = ssl.get_default_verify_paths().cafile
        if not self.test_ca:
            import certifi

            self.test_ca = certifi.where()
        case = selected("statground")
        self.cases["statground"] = case
        self.owner["statground"] = {k: secrets.token_hex(32) for k in ("read", "submit")}
        self.config["profiles"][0]["services"] = {"statground": ["read", "evidence"]}
        job = case["job_id"]
        proof = project(case, receipt(case, runtime_probe_http=200), 200)
        journal = Journal(Store(self.state))
        journal.save(
            job,
            "statground:testgo",
            {"state": "test_verified", "last_result": proof, "observed_at": "2025-11-25T11:00:00Z"},
        )
        recorded = Mock(side_effect=AssertionError("No reader access to production or platform"))
        with patch.object(self, "app", return_value=self.app(recorded_runtime=recorded)):
            async with self.session():
                self.token = (await self.exchange(await self.authorize()))["access_token"]
                for name in ("check_service_health", "get_data_freshness", "check_cdn_contract"):
                    self.assertEqual((await self.invoke(name, service="statground"))["state"], "unknown")
                for kind in ("collected.runtime", "cdn.contract"):
                    self.assertEqual((await self.invoke("get_job_definition", job_type=kind))["state"], "blocked")
                recorded.assert_not_called()
        async with self.session():
            with patch.object(Gateway, "request", side_effect=AssertionError) as request:
                definition = await self.invoke("get_job_definition", job_type="runtime.verify")
                self.assertFalse(definition["can_submit"])
                self.assertEqual(definition["environment"], "testgo")
                status = await self.invoke("get_test_job", service="statground", job_id=job)
                self.assertNotIn("runtime_probe_http", status)
                result = await self.invoke("get_job_result", job_id=job)
                self.assertEqual(result["evidence"]["runtime_probe_http"], 200)
                self.assertEqual(
                    (await self.invoke("get_test_job", service="webr", job_id="0" * 64))["state"], "blocked"
                )
                await self.invoke("submit_job", True, job_type="runtime.verify")
                request.assert_not_called()

    async def test_expired_pairing_and_pending_request(self):
        async with self.session():
            for advance in (310, 920):
                auth = await self.http.get("/authorize", params=self.params())
                consent = auth.headers["location"].removeprefix(ISSUER)
                with patch("time.time", return_value=self.now + advance):
                    response = await self.http.post(consent, data={"code": self.reader_pair})
                    self.assertEqual(response.status_code, 403 if advance == 310 else 400)

    def test_registration_denies_unsafe_config_and_machine_aliases(self):
        original, private = deepcopy(self.config), dict(self.reader)
        for uri in [
            CALLBACK + "*",
            DOT,
            CALLBACK + "?q",
            CALLBACK + "#s",
            CALLBACK + "/../x",
            CALLBACK.replace("https:", "http:"),
            CALLBACK.replace(".com/", ".com.evil.example/"),
        ]:
            self.config["reader"]["redirect_uri"] = uri
            with self.assertRaises(ValueError):
                self.app()
        for services in ({"webr": ["read", "submit"]}, {"webr": ["read", "snapshot"]}, {"platform": ["read"]}):
            self.config = deepcopy(original)
            self.config["profiles"][0]["services"] = services
            with self.assertRaises(ValueError):
                self.app()
        self.config = deepcopy(original)
        grant = {
            "subject": READER,
            "client_id": CLIENT,
            "scopes": [SCOPE],
            "resource": RESOURCE,
            "expires_at": self.now + 60,
        }
        with self.assertRaises(ValueError):
            self.app(grants={secrets.token_hex(32): grant})
        for value in [
            None,
            {**private, "client_id": "other"},
            {**private, "client_secret": self.owner["webr"]["submit"]},
            {**private, "pairing_sha256": digest(self.dot_pair)},
            {**private, "client_secret": ""},
        ]:
            self.reader = value
            with self.assertRaises(ValueError):
                self.app()

    def test_offline_config_check_preserves_state_and_redacts_credential(self):
        command = [
            sys.executable,
            str(Path(__file__).with_name("dot_test_mcp.py")),
            "--check-config",
            "--state",
            str(self.state),
        ]
        for name, data in (
            ("config", self.config),
            ("credentials", self.owner),
            ("reader-credential", self.reader),
        ):
            path = self.root / name
            path.touch(mode=0o600)
            path.write_text(json.dumps(data))
            command.extend(["--" + name, str(path)])
        for mode, expected in ((0o600, 0), (0o644, 2)):
            (self.root / "reader-credential").chmod(mode)
            run = subprocess.run(command, check=False, capture_output=True, timeout=20)
            self.assertEqual(run.returncode, expected)
            self.assertTrue(self.reader["client_secret"].encode() not in run.stdout + run.stderr)
            self.assertFalse(self.state.exists())
