"""Exercise the real SDK consent path against a disposable SQLite backup."""

import importlib.util
import secrets
import sqlite3
import ssl
import unittest
from contextlib import closing
from copy import deepcopy
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

if importlib.util.find_spec("mcp") is None:
    raise unittest.SkipTest("Install scripts/dot_test_mcp_requirements.txt")

import test_reader_oauth as fixtures
from agent_jobs import Gateway, Journal, project
from dot_relink import plan_relink
from dot_test_mcp import Store, digest


class DotRelinkTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        f = self.f = fixtures.OAuthTest()
        f.setUp()
        self.addCleanup(f.doCleanups)
        f.test_ca = ssl.get_default_verify_paths().cafile
        if not f.test_ca:
            import certifi

            f.test_ca = certifi.where()
        f.cases["statground"] = fixtures.selected("statground")
        f.owner["statground"] = {k: secrets.token_hex(32) for k in ("read", "submit")}
        f.config["profiles"][0]["services"] = {"statground": ["read", "evidence"]}
        f.config["pairing"]["operator"]["expires_at"] = 0

    async def pending(self):
        f = self.f
        client = (await f.http.post("/register", json={"redirect_uris": [fixtures.DOT]})).json()
        auth = await f.http.get("/authorize", params=f.params(client["client_id"], fixtures.DOT))
        consent = auth.headers["location"].removeprefix(fixtures.ISSUER)
        req = parse_qs(urlsplit(consent).query)["request"][0]
        return client, consent, digest(req)

    def plan(self, key, now=None):
        f = self.f
        with closing(sqlite3.connect(f.state.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            return plan_relink(db, f.config, key, digest(f.dot_pair), now or f.now)

    async def test_relink_survives_restart_and_preserves_observer_and_uncertain_state(self):
        f = self.f
        f.dot_pair = secrets.token_urlsafe(32)
        case = f.cases["statground"]
        job = case["job_id"]
        proof = project(case, fixtures.receipt(case, runtime_probe_http=200), 200)
        journal = Journal(Store(f.state))
        journal.save(
            job,
            "statground:testgo",
            {"state": "test_verified", "last_result": proof, "observed_at": "2026-12-25T00:00:00Z"},
        )
        other = f.cases["webr"]["job_id"]
        journal.save(other, "webr:testgo", {"state": "reconcile_required", "posts": 1})
        journal.record_actor(other, "original")
        async with f.session():
            reader = (await f.exchange(await f.authorize()))["access_token"]
            dot, consent, key = await self.pending()
            await self.pending()  # A newer DCR request must not influence the selection.
        original = deepcopy(f.config)
        before = f.state.read_bytes()
        updated = self.plan(key)
        self.assertTrue(f.config == original and f.state.read_bytes() == before)
        self.assertTrue(updated["profiles"][-1]["client_id"] == dot["client_id"])
        self.assertTrue(updated["profiles"][:-1] == original["profiles"])
        self.assertTrue(updated["reader"] == original["reader"])
        self.assertEqual(updated["profiles"][-1]["services"], {s: ["read", "submit"] for s in f.cases})
        f.config = updated
        backup = f.root / "copy.db"
        with closing(sqlite3.connect(f.state)) as source, closing(sqlite3.connect(backup)) as dest:
            source.backup(dest)
            self.assertEqual(dest.execute("PRAGMA quick_check").fetchone(), ("ok",))
        f.state = backup
        async with f.session():
            approved = await f.http.post(consent, data={"code": f.dot_pair})
            self.assertEqual(approved.status_code, 303)
            self.assertEqual((await f.http.post(consent, data={"code": f.dot_pair})).status_code, 400)
            code = parse_qs(urlsplit(approved.headers["location"]).query)["code"][0]
            grant = await f.exchange(
                {
                    "grant_type": "authorization_code",
                    "code": code,
                    "redirect_uri": fixtures.DOT,
                    "code_verifier": f.verifier,
                    "resource": fixtures.RESOURCE,
                },
                client=dot["client_id"],
                secret=dot["client_secret"],
            )
        with patch.object(Gateway, "request", side_effect=AssertionError) as owner:
            async with f.session():
                f.token = grant["access_token"]
                self.assertEqual(len((await f.rpc(f.token))["tools"]), 14)
                await f.invoke("list_available_jobs", True, agent_id="external-reader")
                self.assertTrue((await f.invoke("get_job_definition", job_type="runtime.verify"))["can_submit"])
                self.assertEqual((await f.invoke("submit_job", job_type="r.publish"))["state"], "blocked")
                f.token = reader
                self.assertEqual(len((await f.rpc(reader))["tools"]), 10)
                self.assertEqual((await f.invoke("get_job_result", job_id=job))["verification"], "passed")
                await f.invoke("list_available_jobs", True, agent_id="operator")
                owner.assert_not_called()
        self.assertEqual(Journal(Store(backup)).get(other), journal.get(other))

    async def test_only_exact_spent_pairing_can_be_replaced_before_expiry(self):
        f = self.f
        previous = f.config["pairing"]["operator"]
        previous["expires_at"] = f.now + 18000
        async with f.session():
            _, _, key = await self.pending()
        f.dot_pair = secrets.token_urlsafe(32)
        with closing(Store(f.state).connect()) as db, db:
            db.execute(
                "INSERT INTO oauth_state VALUES ('used', ?, '{}', ?)",
                (f.config["pairing"]["verification"]["sha256"], previous["expires_at"]),
            )
        with self.assertRaisesRegex(ValueError, "still active"):
            self.plan(key)
        with closing(Store(f.state).connect()) as db, db:
            db.execute(
                "INSERT INTO oauth_state VALUES ('used', ?, '{}', ?)",
                (previous["sha256"], previous["expires_at"] - 1),
            )
        with self.assertRaisesRegex(ValueError, "still active"):
            self.plan(key)
        with closing(Store(f.state).connect()) as db, db:
            db.execute(
                "UPDATE oauth_state SET expires=? WHERE kind='used' AND key=?",
                (previous["expires_at"], previous["sha256"]),
            )
        before = f.state.read_bytes()
        updated = self.plan(key)
        self.assertTrue(updated["pairing"]["operator"]["sha256"] == digest(f.dot_pair))
        self.assertLessEqual(updated["pairing"]["operator"]["expires_at"], f.now + 900)
        self.assertTrue(previous["sha256"] != digest(f.dot_pair))
        self.assertTrue(f.state.read_bytes() == before)

    async def test_relink_fails_closed_for_wrong_request_expiry_or_profile(self):
        f = self.f
        async with f.session():
            dot, _, key = await self.pending()
        with self.assertRaisesRegex(ValueError, "reuse"):
            self.plan(key)
        f.dot_pair = secrets.token_urlsafe(32)
        with self.assertRaisesRegex(ValueError, "missing"):
            self.plan(digest("different-request"))
        with self.assertRaisesRegex(ValueError, "expiring"):
            self.plan(key, f.now + 901)
        f.config["profiles"].append({"client_id": dot["client_id"]})
        with self.assertRaisesRegex(ValueError, "profile"):
            self.plan(key)
