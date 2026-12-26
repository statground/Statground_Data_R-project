"""OAuth-protected MCP tools for the owner's registered Dot TEST jobs."""

import argparse
import json
import logging
import re
import secrets
import sqlite3
import ssl
import time
from contextlib import closing
from hashlib import sha256
from hmac import compare_digest
from html import escape
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

import httpx
import uvicorn
from agent_jobs import EXPECTED, Gateway, identity, profile_map
from agent_tools import StrictMCP, caller, install, observations
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.provider import (
    AccessToken,
    AuthorizationCode,
    AuthorizeError,
    RefreshToken,
    RegistrationError,
    TokenError,
    construct_redirect_uri,
)
from mcp.server.auth.settings import (
    AuthSettings,
    ClientRegistrationOptions,
    RevocationOptions,
)
from mcp.server.transport_security import TransportSecuritySettings
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken
from mcp.types import ToolAnnotations
from starlette.responses import HTMLResponse, RedirectResponse

SCOPE = "dot:test"
RESOURCE_PATH = "/dot-test-mcp/mcp"
ISSUER_PATH = "/dot-test-mcp"
EXISTING_CASES = {"webr": ("testgo", "community.review"), "mirtype": ("test", "editorial.prepare")}
STATGROUND_TEST_UPSTREAM = "https://192.168.0.8:19083"
TestService = Literal["webr", "mirtype", "statground"]
CLIENT_CALLBACK = re.compile(r"/connector/oauth/[A-Za-z0-9_-]{12,120}")
HEX = re.compile(r"[0-9a-f]{64}")
PAIRS = frozenset({"operator", "verification"})
READY_LIFETIME = 900
ACCESS_LIFETIME = 3600
REFRESH_LIFETIME = 86400


def digest(value):
    return sha256(value.encode()).hexdigest()


def permitted_callback(uri):
    parts = urlsplit(str(uri))
    return (
        parts.scheme == "https"
        and parts.netloc == "chatgpt.com"
        and not parts.query
        and not parts.fragment
        and (
            parts.path == "/connector_platform_oauth_redirect" or CLIENT_CALLBACK.fullmatch(parts.path) is not None
        )
    )


class Store:
    """Private OAuth grants, pairing use, and pending redirects survive a restart."""

    def __init__(self, file):
        self.file = file
        with closing(self.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS oauth_state (
                kind TEXT NOT NULL, key TEXT NOT NULL, data TEXT NOT NULL, expires INTEGER NOT NULL,
                PRIMARY KEY (kind, key))""")

    def connect(self):
        return sqlite3.connect(self.file, isolation_level="IMMEDIATE", timeout=5)

    def put(self, kind, key, data, expires):
        with closing(self.connect()) as db, db:
            db.execute("DELETE FROM oauth_state WHERE expires<?", (time.time(),))
            db.execute("INSERT INTO oauth_state VALUES (?,?,?,?)", (kind, digest(key), json.dumps(data), expires))

    def get(self, kind, key, *, consume=False):
        index = (kind, digest(key), time.time())
        with closing(self.connect()) as db, db:
            if consume:
                row = db.execute(
                    "DELETE FROM oauth_state WHERE kind=? AND key=? AND expires>=? RETURNING data", index
                ).fetchone()
            else:
                row = db.execute(
                    "SELECT data FROM oauth_state WHERE kind=? AND key=? AND expires>=?", index
                ).fetchone()
        return json.loads(row[0]) if row else None

    def consume_pair(self, pending, pairing_hash, expires):
        with closing(self.connect()) as db, db:
            used = db.execute(
                "INSERT OR IGNORE INTO oauth_state VALUES ('used', ?, '{}', ?)", (pairing_hash, expires)
            )
            if used.rowcount != 1:
                return None
            row = db.execute(
                "DELETE FROM oauth_state WHERE kind='pending' AND key=? AND expires>=? RETURNING data",
                (digest(pending), time.time()),
            ).fetchone()
            if row is None:
                db.rollback()
                return None
        return json.loads(row[0])

    def revoke_family(self, family):
        with closing(self.connect()) as db, db:
            db.execute(
                "DELETE FROM oauth_state WHERE kind IN ('access','refresh') AND json_extract(data, '$.family')=?",
                (family,),
            )


class OAuth:
    def __init__(self, store, issuer, pairs, grants=None):
        self.store = store
        self.issuer = issuer
        self.resource = issuer + "/mcp"
        self.pairs = pairs
        self.grants = grants or {}

    async def register_client(self, client):
        if len(client.redirect_uris) != 1 or not permitted_callback(client.redirect_uris[0]):
            raise RegistrationError("invalid_redirect_uri", "Use a ChatGPT connector callback.")
        if client.token_endpoint_auth_method not in {"client_secret_basic", "client_secret_post", "none"}:
            raise RegistrationError("invalid_client_metadata", "Unsupported client authentication method.")
        self.store.put(
            "client", client.client_id, client.model_dump(mode="json"), int(time.time()) + 7 * REFRESH_LIFETIME
        )

    async def get_client(self, client_id):
        row = self.store.get("client", client_id)
        return OAuthClientInformationFull.model_validate(row) if row else None

    async def authorize(self, client, params):
        if params.resource != self.resource or params.scopes != [SCOPE]:
            raise AuthorizeError("invalid_scope", "Use the registered resource and dot:test scope.")
        pending = secrets.token_urlsafe(24)
        self.store.put(
            "pending",
            pending,
            {"params": params.model_dump(mode="json"), "client_id": client.client_id},
            int(time.time()) + READY_LIFETIME,
        )
        return self.issuer + "/consent?request=" + pending

    async def consent(self, request):
        # Browsers apply form-action to the OAuth callback after the consent POST.
        pending = request.query_params.get("request", "")
        headers = {
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
            "X-Frame-Options": "DENY",
            "Content-Security-Policy": "default-src 'none'; form-action 'self' https://chatgpt.com; frame-ancestors 'none'; base-uri 'none'",
        }
        if not re.fullmatch(r"[A-Za-z0-9_-]{32}", pending) or not self.store.get("pending", pending):
            return HTMLResponse(
                "연결 요청이 만료됐거나 이미 승인에 사용됐습니다. ChatGPT 플러그인 화면에서 연결을 다시 시작해 주세요.",
                400,
                headers,
            )
        if request.method == "GET":
            action = escape(self.issuer + "/consent?request=" + pending, quote=True)
            return HTMLResponse(
                f'''<!doctype html><html lang="ko"><meta charset="utf-8"><title>Dot TEST 연결</title>
                <h1>Dot TEST 연결</h1><p>Web-R·MirType의 지정된 TEST 작업 제출과 조회를 승인합니다.</p>
                <form method="post" action="{action}"><label>일회용 연결 코드
                <input type="password" name="code" required maxlength="128" autocomplete="one-time-code"></label>
                <button type="submit">연결 승인</button></form></html>''',
                headers=headers,
            )
        raw = await request.body()
        if len(raw) > 1024:
            return HTMLResponse("Invalid connection request.", 400, headers)
        data = await request.form()
        code = data.get("code", "")
        pairing_hash = digest(code) if isinstance(code, str) else ""
        now = int(time.time())
        pairing = next(
            (
                name
                for name, spec in self.pairs.items()
                if now < spec["expires_at"] and compare_digest(spec["sha256"], pairing_hash)
            ),
            None,
        )
        if pairing is None:
            return HTMLResponse("Connection code is invalid or expired.", 403, headers)
        row = self.store.consume_pair(pending, pairing_hash, self.pairs[pairing]["expires_at"])
        if row is None:
            return HTMLResponse("Connection code or request was already used.", 403, headers)
        params = row["params"]
        record = AuthorizationCode(
            code=secrets.token_urlsafe(32),
            client_id=row["client_id"],
            scopes=[SCOPE],
            expires_at=now + 90,
            code_challenge=params["code_challenge"],
            redirect_uri=params["redirect_uri"],
            redirect_uri_provided_explicitly=params["redirect_uri_provided_explicitly"],
            resource=self.resource,
            subject=pairing,
        )
        self.store.put(
            "code", record.code, record.model_dump(mode="json", exclude={"code"}), int(record.expires_at)
        )
        return RedirectResponse(
            construct_redirect_uri(str(record.redirect_uri), code=record.code, state=params["state"]),
            status_code=303,
            headers=headers,
        )

    async def load_authorization_code(self, client, authorization_code):
        row = self.store.get("code", authorization_code)
        return (
            AuthorizationCode(code=authorization_code, **row)
            if row and row["client_id"] == client.client_id
            else None
        )

    def issue(self, client_id, subject, family, refresh_expires):
        now = int(time.time())
        access_token = secrets.token_urlsafe(32)
        refresh_token = secrets.token_urlsafe(32)
        claims = {
            "client_id": client_id,
            "scopes": [SCOPE],
            "resource": self.resource,
            "subject": subject,
            "family": family,
        }
        access_expires = min(now + ACCESS_LIFETIME, refresh_expires)
        self.store.put("access", access_token, {**claims, "expires_at": access_expires}, access_expires)
        self.store.put("refresh", refresh_token, {**claims, "expires_at": refresh_expires}, refresh_expires)
        return OAuthToken(
            access_token=access_token, refresh_token=refresh_token, expires_in=access_expires - now, scope=SCOPE
        )

    async def exchange_authorization_code(self, client, authorization_code):
        row = self.store.get("code", authorization_code.code, consume=True)
        if not row or row["client_id"] != client.client_id:
            raise TokenError("invalid_grant")
        lifetime = REFRESH_LIFETIME if row["subject"] == "operator" else 600
        return self.issue(client.client_id, row["subject"], secrets.token_urlsafe(16), int(time.time()) + lifetime)

    async def load_refresh_token(self, client, refresh_token):
        row = self.store.get("refresh", refresh_token)
        return (
            self.token(RefreshToken, refresh_token, row) if row and row["client_id"] == client.client_id else None
        )

    async def exchange_refresh_token(self, client, refresh_token, scopes):
        row = self.store.get("refresh", refresh_token.token, consume=True)
        if not row or row["client_id"] != client.client_id or set(scopes) != {SCOPE}:
            raise TokenError("invalid_grant")
        return self.issue(client.client_id, row["subject"], row["family"], row["expires_at"])

    async def load_access_token(self, token):
        # Optional short-lived, owner-provisioned OAuth reference tokens.
        grant = self.grants.get(digest(token))
        if grant and grant["expires_at"] > time.time() and not self.store.get("revoked", token):
            return AccessToken(token=token, **grant)
        return self.token(AccessToken, token, self.store.get("access", token))

    @staticmethod
    def token(model, value, row):
        if row:
            return model(token=value, **{key: item for key, item in row.items() if key != "family"})
        return None

    async def revoke_token(self, token):
        grant = self.grants.get(digest(token.token))
        if grant:
            self.store.put("revoked", token.token, True, grant["expires_at"])
            return
        row = self.store.get("access" if isinstance(token, AccessToken) else "refresh", token.token)
        if row:
            self.store.revoke_family(row["family"])


def parse_cases(cases):
    if set(cases) not in (set(EXISTING_CASES), set(EXPECTED)):
        raise ValueError("TEST verification scope differs from the registered services")
    for service, case in cases.items():
        env, job_type = EXPECTED[service]
        content = case["request"]
        expected_fields = {
            "app",
            "schema",
            "target_environment",
            "job_type",
            "repository",
            "commit_sha",
            "content_ids",
            "run_key",
            "idempotency_key",
        }
        if (
            set(content) != expected_fields
            or content["app"] != service
            or content["target_environment"] != env
            or content["job_type"] != job_type
            or content["schema"] != "owned-publication.request.v1"
        ):
            raise ValueError("unregistered TEST job")
        if identity(content) != case["job_id"]:
            raise ValueError("case does not match the registered job ID")
    return cases


def create_app(
    origin, state, config, credentials, upstream="http://127.0.0.1:19082", statground_ca=None, grants=None
):
    cases = parse_cases(config["cases"])
    if set(credentials) != set(cases) or any(set(v) != {"submit", "read"} for v in credentials.values()):
        raise ValueError("missing scoped owner credentials")
    scoped = [token for v in credentials.values() for token in v.values()]
    if len(scoped) != len(set(scoped)) or not all(HEX.fullmatch(token) for token in scoped):
        raise ValueError("invalid scoped owner credentials")
    if ("statground" in cases) != (statground_ca is not None):
        raise ValueError("The private Statground TEST connection requires its pinned CA")
    statground_tls = ssl.create_default_context(cafile=str(statground_ca)) if statground_ca else None
    pairs = config["pairing"]
    if (
        set(pairs) != PAIRS
        or not all(HEX.fullmatch(v["sha256"]) for v in pairs.values())
        or len({v["sha256"] for v in pairs.values()}) != len(pairs)
    ):
        raise ValueError("invalid pairing configuration")
    issuer = origin + ISSUER_PATH
    common = "profiles" in config
    profiles = profile_map(config.get("profiles", []), cases)
    for fingerprint, grant in (grants or {}).items():
        if (
            not HEX.fullmatch(fingerprint)
            or fingerprint in {digest(s) for s in scoped}
            or fingerprint in {v["sha256"] for v in pairs.values()}
            or set(grant) != {"subject", "client_id", "resource", "scopes", "expires_at"}
            or grant["resource"] != origin + RESOURCE_PATH
            or grant["scopes"] != [SCOPE]
            or (grant["subject"], grant["client_id"]) not in profiles
            or grant["subject"] in PAIRS
            or type(grant["expires_at"]) is not int
            or grant["expires_at"] > time.time() + ACCESS_LIFETIME
        ):
            raise ValueError("Invalid scoped reference grant")
    oauth = OAuth(Store(state), issuer, pairs, grants)
    auth = AuthSettings(
        issuer_url=issuer,
        resource_server_url=origin + RESOURCE_PATH,
        validate_token_resource=True,
        required_scopes=[SCOPE],
        revocation_options=RevocationOptions(enabled=True),
        client_registration_options=ClientRegistrationOptions(
            enabled=True, valid_scopes=[SCOPE], default_scopes=[SCOPE]
        ),
    )
    server = StrictMCP(
        "Statground TEST" if common else "Dot TEST 검증",
        auth_server_provider=oauth,
        auth=auth,
        stateless_http=True,
        json_response=True,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=[urlsplit(origin).netloc],
            allowed_origins=[origin, "https://chatgpt.com"],
        ),
    )

    async def transport_job(service, submit):
        case = cases[service]
        route = f"/internal/v1/dot/{service}/jobs"
        headers = {"Authorization": "Bearer " + credentials[service]["submit" if submit else "read"]}
        if service == "statground":
            transport = {"base_url": STATGROUND_TEST_UPSTREAM, "verify": statground_tls}
        else:
            transport = {"base_url": upstream}
        try:
            async with httpx.AsyncClient(**transport, timeout=10, trust_env=False) as client:
                if submit:
                    r = await client.post(route, headers=headers, json=case["request"])
                else:
                    r = await client.get(f"{route}/{case['job_id']}", headers=headers)
        except httpx.HTTPError:
            raise OSError("Owner unavailable") from None
        codes = (200, 201) if service == "statground" else (200, 202)
        return r.status_code, r.json() if r.status_code in (codes if submit else (200,)) else None

    gateway = Gateway(cases, oauth.store, transport_job)

    async def owner_job(service, submit):
        if service not in cases:
            return {"service": service, "state": "unregistered_job"}
        if common:
            actor, rights = caller(profiles)
            if ("submit" if submit else "read") not in rights.get(service, ()):
                return {"service": service, "state": "blocked", "reason": "forbidden"}
        else:
            actor = get_access_token().subject
        return await gateway.request(service, submit, actor)

    if common:
        install(
            server, gateway, profiles, observations(json.dumps(item) for item in config.get("observations", []))
        )

    @server.tool(
        structured_output=True,
        annotations=ToolAnnotations(
            readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False
        ),
    )
    async def submit_test_job(service: TestService) -> dict[str, str | int | bool]:
        """Submit the one registered, nonpublishing TEST verification case for the selected service."""
        return await owner_job(service, submit=True)

    @server.tool(
        structured_output=True,
        annotations=ToolAnnotations(
            readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
        ),
    )
    async def get_test_job(service: TestService, job_id: str) -> dict[str, str | int | bool]:
        """Look up the job ID returned by submit_test_job for the same service."""
        if (
            service not in cases
            or not HEX.fullmatch(job_id)
            or not compare_digest(cases[service]["job_id"], job_id)
        ):
            return {"service": service, "state": "unregistered_job"}
        return await owner_job(service, submit=False)

    @server.custom_route("/consent", ["GET", "POST"])
    async def consent(request):
        return await oauth.consent(request)

    return server.streamable_http_app()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--credentials", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--socket-fd", type=int, default=3)
    parser.add_argument("--agent-grants", type=Path)
    parser.add_argument("--statground-ca", type=Path)
    parser.add_argument("--statground-credentials", type=Path)
    options = parser.parse_args()
    config = json.loads(options.config.read_bytes())
    credentials = json.loads(options.credentials.read_bytes())
    if options.statground_credentials:
        if "statground" in credentials:
            raise ValueError("The Statground TEST credential has a separate owner scope")
        credentials["statground"] = json.loads(options.statground_credentials.read_bytes())
    app = create_app(
        config["origin"],
        options.state,
        config,
        credentials,
        statground_ca=options.statground_ca,
        grants=json.loads(options.agent_grants.read_bytes()) if options.agent_grants else None,
    )
    # Prevent transport request logs from disclosing the private owner URL.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    uvicorn.run(
        app, fd=options.socket_fd, access_log=False, log_level="warning", server_header=False, timeout_keep_alive=5
    )


if __name__ == "__main__":
    main()
