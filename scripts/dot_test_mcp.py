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
from tempfile import TemporaryDirectory
from typing import Literal
from urllib.parse import urlsplit

import httpx
import uvicorn
from agent_jobs import EXPECTED, Gateway, identity, profile_map
from agent_tools import StrictMCP, caller, install, observations, recorded_status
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
from reader_oauth import (
    PREFIX,
    READER,
    SCOPE,
    OAuthParameters,
    permitted_callback,
    private_credential,
    registration,
    unique,
)
from starlette.responses import HTMLResponse, RedirectResponse

RESOURCE_PATH = "/dot-test-mcp/mcp"
ISSUER_PATH = "/dot-test-mcp"
EXISTING_CASES = {"webr": ("testgo", "community.review"), "mirtype": ("test", "editorial.prepare")}
STATGROUND_TEST_UPSTREAM = "https://192.168.0.8:19083"
TestService = Literal["webr", "mirtype", "statground"]
HEX = re.compile(r"[0-9a-f]{64}")
PAIRS = frozenset({"operator", "verification"})
READY_LIFETIME = 900
ACCESS_LIFETIME = 3600
REFRESH_LIFETIME = 86400


def digest(value):
    return sha256(value.encode()).hexdigest()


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

    def consume_pair(self, pending, pairing_hash, expires, kind):
        with closing(self.connect()) as db, db:
            used = db.execute(
                "INSERT OR IGNORE INTO oauth_state VALUES ('used', ?, '{}', ?)", (pairing_hash, expires)
            )
            if used.rowcount != 1:
                return None
            row = db.execute(
                "DELETE FROM oauth_state WHERE kind=? AND key=? AND expires>=? RETURNING data",
                (kind, digest(pending), time.time()),
            ).fetchone()
            if row is None:
                db.rollback()
                return None
        return json.loads(row[0])

    def revoke_family(self, family, namespace=""):
        with closing(self.connect()) as db, db:
            db.execute(
                "DELETE FROM oauth_state WHERE kind IN (?,?) AND json_extract(data, '$.family')=?",
                (namespace + "access", namespace + "refresh", family),
            )


class OAuth:
    def __init__(self, store, issuer, pairs, grants=None, reader=None):
        self.store = store
        self.issuer = issuer
        self.resource = issuer + "/mcp"
        self.pairs = pairs
        self.grants = grants or {}
        self.reader = reader

    def namespace(self, client_id):
        if self.reader and self.reader.client.client_id == client_id:
            return self.reader.namespace
        return ""

    def bound(self, row, client_id):
        if (
            not row
            or row["client_id"] != client_id
            or row["resource"] != self.resource
            or row["scopes"] != [SCOPE]
        ):
            return False
        if self.namespace(client_id):
            return row["subject"] == READER
        return not client_id.startswith(PREFIX) and row["subject"] in PAIRS

    async def register_client(self, client):
        if (
            client.client_id.startswith(PREFIX)
            or not client.redirect_uris
            or len(client.redirect_uris) != 1
            or not permitted_callback(client.redirect_uris[0])
        ):
            raise RegistrationError("invalid_redirect_uri", "Use a ChatGPT connector callback.")
        if client.token_endpoint_auth_method not in {"client_secret_basic", "client_secret_post", "none"}:
            raise RegistrationError("invalid_client_metadata", "Unsupported client authentication method.")
        self.store.put(
            "client", client.client_id, client.model_dump(mode="json"), int(time.time()) + 7 * REFRESH_LIFETIME
        )

    async def get_client(self, client_id):
        if self.namespace(client_id):
            return self.reader.client
        if client_id.startswith(PREFIX):
            return None
        row = self.store.get("client", client_id)
        return OAuthClientInformationFull.model_validate(row) if row else None

    async def authorize(self, client, params):
        if params.resource != self.resource or params.scopes != [SCOPE]:
            raise AuthorizeError("invalid_scope", "Use the registered resource and dot:test scope.")
        namespace = self.namespace(client.client_id)
        if namespace and (
            not params.redirect_uri_provided_explicitly or str(params.redirect_uri) != self.reader.callback
        ):
            raise AuthorizeError("invalid_request", "Use the registered redirect.")
        pending = ("r." if namespace else "") + secrets.token_urlsafe(24)
        self.store.put(
            namespace + "pending",
            pending,
            {"params": params.model_dump(mode="json"), "client_id": client.client_id},
            int(time.time()) + READY_LIFETIME,
        )
        return self.issuer + "/consent?request=" + pending

    async def consent(self, request):
        # Browsers apply form-action to the OAuth callback after the consent POST.
        pending = request.query_params.get("request", "")
        reader = self.reader if pending.startswith("r.") or "resume" in request.query_params else None
        namespace = reader.namespace if reader else ""
        origin = reader.origin if reader else "https://chatgpt.com"
        headers = {
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
            "X-Frame-Options": "DENY",
            "Content-Security-Policy": f"default-src 'none'; form-action 'self' {origin}; frame-ancestors 'none'; base-uri 'none'",
        }
        if "resume" in request.query_params:
            # Never let a chained provider redirect inherit a form submission's CSP.
            # Only a new top-level GET can redeem this short-lived, single-use handle.
            handle = request.query_params["resume"]
            row = None
            if (
                self.reader
                and request.method == "GET"
                and len(request.query_params.multi_items()) == 1
                and re.fullmatch(r"[A-Za-z0-9_-]{43}", handle)
            ):
                namespace = self.reader.namespace
                row = self.store.get(namespace + "resume", handle, consume=True)
            if (
                not row
                or row["client_id"] != self.reader.client.client_id
                or row["params"]["resource"] != self.resource
                or row["params"]["redirect_uri"] != self.reader.callback
            ):
                return HTMLResponse(
                    "연결을 이미 처리했거나 요청이 만료됐습니다. Gemini에서 연결 상태를 확인하세요.", 400, headers
                )
            logging.getLogger("statground.reader").info("reader.callback")
            return self.issue_code(row, READER, namespace, headers)
        row = (
            self.store.get(namespace + "pending", pending)
            if re.fullmatch(r"(?:r\.)?[A-Za-z0-9_-]{32}", pending)
            else None
        )
        if (
            not row
            or self.namespace(row["client_id"]) != namespace
            or row["params"]["resource"] != self.resource
            or (reader and row["params"]["redirect_uri"] != reader.callback)
            or (not reader and not permitted_callback(row["params"]["redirect_uri"]))
        ):
            return HTMLResponse(
                "연결 요청이 만료됐거나 이미 승인에 사용됐습니다. 연결을 요청한 앱에서 연결을 다시 시작해 주세요.",
                400,
                headers,
            )
        if request.method == "GET":
            action = escape(self.issuer + "/consent?request=" + pending, quote=True)
            title = "Statground TEST 읽기 전용 연결" if reader else "Dot TEST 연결"
            description = (
                f"Google Gemini · {escape(', '.join(reader.services))} 업무 정의와 저장된 TEST 결과만 조회합니다. 실행·게시 권한은 없습니다."
                if reader
                else "허용된 서비스의 지정된 TEST 작업 제출과 조회를 승인합니다."
            )
            return HTMLResponse(
                f'''<!doctype html><html lang="ko"><meta charset="utf-8"><title>{title}</title>
                <h1>{title}</h1><p>{description}</p>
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
        pairs = {READER: reader.pairing} if reader else self.pairs
        pairing = next(
            (
                name
                for name, spec in pairs.items()
                if now < spec["expires_at"] and compare_digest(spec["sha256"], pairing_hash)
            ),
            None,
        )
        if pairing is None:
            return HTMLResponse("Connection code is invalid or expired.", 403, headers)
        row = self.store.consume_pair(pending, pairing_hash, pairs[pairing]["expires_at"], namespace + "pending")
        if row is None:
            return HTMLResponse("Connection code or request was already used.", 403, headers)
        if reader:
            # Do not put a provider URL, OAuth code or state into the HTML.
            handle = secrets.token_urlsafe(32)
            self.store.put(namespace + "resume", handle, row, now + 60)
            url = escape(self.issuer + "/consent?resume=" + handle, quote=True)
            headers["Content-Security-Policy"] = (
                "default-src 'none'; form-action 'none'; frame-ancestors 'none'; base-uri 'none'"
            )
            return HTMLResponse(
                f'<!doctype html><html lang="ko"><meta charset="utf-8">'
                f'<meta http-equiv="refresh" content="0;url={url}">'
                "<title>Statground TEST 연결</title><h1>읽기 전용 승인이 완료됐습니다.</h1>"
                f'<p>자동으로 이동하지 않으면 <a href="{url}">Gemini로 돌아가기</a>를 누르세요.</p></html>',
                headers=headers,
            )
        return self.issue_code(row, pairing, namespace, headers)

    def issue_code(self, row, pairing, namespace, headers):
        params = row["params"]
        record = AuthorizationCode(
            code=secrets.token_urlsafe(32),
            client_id=row["client_id"],
            scopes=[SCOPE],
            expires_at=int(time.time()) + 90,
            code_challenge=params["code_challenge"],
            redirect_uri=params["redirect_uri"],
            redirect_uri_provided_explicitly=params["redirect_uri_provided_explicitly"],
            resource=self.resource,
            subject=pairing,
        )
        self.store.put(
            namespace + "code",
            record.code,
            record.model_dump(mode="json", exclude={"code"}),
            int(record.expires_at),
        )
        return RedirectResponse(
            construct_redirect_uri(str(record.redirect_uri), code=record.code, state=params["state"]),
            status_code=303,
            headers=headers,
        )

    async def load_authorization_code(self, client, authorization_code):
        row = self.store.get(self.namespace(client.client_id) + "code", authorization_code)
        return AuthorizationCode(code=authorization_code, **row) if self.bound(row, client.client_id) else None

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
        namespace = self.namespace(client_id)
        self.store.put(
            namespace + "access", access_token, {**claims, "expires_at": access_expires}, access_expires
        )
        self.store.put(
            namespace + "refresh", refresh_token, {**claims, "expires_at": refresh_expires}, refresh_expires
        )
        return OAuthToken(
            access_token=access_token, refresh_token=refresh_token, expires_in=access_expires - now, scope=SCOPE
        )

    async def exchange_authorization_code(self, client, authorization_code):
        row = self.store.get(self.namespace(client.client_id) + "code", authorization_code.code, consume=True)
        if not self.bound(row, client.client_id):
            raise TokenError("invalid_grant")
        lifetime = REFRESH_LIFETIME if row["subject"] in {"operator", READER} else 600
        return self.issue(client.client_id, row["subject"], secrets.token_urlsafe(16), int(time.time()) + lifetime)

    async def load_refresh_token(self, client, refresh_token):
        row = self.store.get(self.namespace(client.client_id) + "refresh", refresh_token)
        return self.token(RefreshToken, refresh_token, row) if self.bound(row, client.client_id) else None

    async def exchange_refresh_token(self, client, refresh_token, scopes):
        row = self.store.get(self.namespace(client.client_id) + "refresh", refresh_token.token, consume=True)
        if not self.bound(row, client.client_id) or scopes != [SCOPE]:
            raise TokenError("invalid_grant")
        return self.issue(client.client_id, row["subject"], row["family"], row["expires_at"])

    async def load_access_token(self, token):
        # Optional short-lived, owner-provisioned OAuth reference tokens.
        grant = self.grants.get(digest(token))
        if grant and grant["expires_at"] > time.time() and not self.store.get("revoked", token):
            return AccessToken(token=token, **grant)
        if self.reader:
            row = self.store.get(self.reader.namespace + "access", token)
            if self.bound(row, self.reader.client.client_id):
                return self.token(AccessToken, token, row)
        row = self.store.get("access", token)
        if row and not self.namespace(row["client_id"]) and self.bound(row, row["client_id"]):
            return self.token(AccessToken, token, row)
        return None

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
        namespace = self.namespace(token.client_id)
        row = self.store.get(namespace + ("access" if isinstance(token, AccessToken) else "refresh"), token.token)
        if self.bound(row, token.client_id):
            self.store.revoke_family(row["family"], namespace)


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
    origin,
    state,
    config,
    credentials,
    upstream="http://127.0.0.1:19082",
    statground_ca=None,
    grants=None,
    reader_credential=None,
    collection_plans=None,
    collection_readiness=None,
    recorded_runtime=None,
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
    reserved = {digest(s) for s in scoped} | {v["sha256"] for v in pairs.values()}
    reader = registration(config, reader_credential, profiles, cases, reserved | set(grants or {}))
    for fingerprint, grant in (grants or {}).items():
        if (
            not HEX.fullmatch(fingerprint)
            or fingerprint in reserved
            or set(grant) != {"subject", "client_id", "resource", "scopes", "expires_at"}
            or grant["resource"] != origin + RESOURCE_PATH
            or grant["scopes"] != [SCOPE]
            or (grant["subject"], grant["client_id"]) not in profiles
            or grant["subject"] in PAIRS | {READER}
            or grant["client_id"].startswith(PREFIX)
            or type(grant["expires_at"]) is not int
            or grant["expires_at"] > time.time() + ACCESS_LIFETIME
        ):
            raise ValueError("Invalid scoped reference grant")
    oauth = OAuth(Store(state), issuer, pairs, grants, reader)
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
    # Owner-injected reader only. The CLI has no binding, worker or execution path.
    gateway.recorded_runtime = recorded_runtime
    if "statground_editorial" in config:
        from statground_editorial import register

        register(gateway, Path(state), config, profiles, READER)

    async def owner_job(service, submit):
        if service not in cases:
            return {"service": service, "state": "unregistered_job"}
        if common:
            actor, rights = caller(profiles)
            if ("submit" if submit else "read") not in rights.get(service, ()):
                return {"service": service, "state": "blocked", "reason": "forbidden"}
        else:
            actor = get_access_token().subject
        if get_access_token().subject == READER:
            if submit:
                return {"service": service, "state": "blocked", "reason": "forbidden"}
            return recorded_status(gateway, service)
        return await gateway.request(service, submit, actor)

    if common:
        from collection_jobs import Collections

        install(
            server,
            gateway,
            profiles,
            observations(json.dumps(item) for item in config.get("observations", [])),
            config.get("shopping"),
            Collections(gateway.journal, collection_plans, readiness=collection_readiness),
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
        if common and "read" not in caller(profiles)[1].get(service, ()):
            return {"service": service, "state": "blocked", "reason": "forbidden"}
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

    app = server.streamable_http_app()
    guarded = {"/authorize", "/token", "/revoke", "/register"}
    for route in app.routes:
        if route.path in guarded:
            route.app = OAuthParameters(route.app, oauth, route.path)
            guarded.remove(route.path)
    if guarded:
        raise ValueError("Missing OAuth route")
    return app


def configured_app(options, state):
    config = json.loads(options.config.read_bytes(), object_pairs_hook=unique)
    credentials = json.loads(options.credentials.read_bytes())
    if options.statground_credentials:
        if "statground" in credentials:
            raise ValueError("The Statground TEST credential has a separate owner scope")
        credentials["statground"] = json.loads(options.statground_credentials.read_bytes())
    return create_app(
        config["origin"],
        state,
        config,
        credentials,
        statground_ca=options.statground_ca,
        reader_credential=private_credential(options.reader_credential) if options.reader_credential else None,
        grants=json.loads(options.agent_grants.read_bytes()) if options.agent_grants else None,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--credentials", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--socket-fd", type=int, default=3)
    parser.add_argument("--agent-grants", type=Path)
    parser.add_argument("--reader-credential", type=Path)
    parser.add_argument("--check-config", action="store_true", help="Use temporary state and do not serve")
    parser.add_argument("--statground-ca", type=Path)
    parser.add_argument("--statground-credentials", type=Path)
    options = parser.parse_args()
    try:
        if options.check_config:
            with TemporaryDirectory() as temp:
                configured_app(options, Path(temp) / "check.sqlite3")
            print("Configuration valid. No server started.")
            return
        app = configured_app(options, options.state)
    except (KeyError, TypeError, ValueError, OSError):
        parser.error("Invalid TEST configuration or credential")
    # Prevent transport request logs from disclosing the private owner URL.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    if options.reader_credential:
        # Only fixed checkpoints. Never log request data, headers, handles or URLs.
        checkpoints = logging.getLogger("statground.reader")
        checkpoints.setLevel(logging.INFO)
        checkpoints.propagate = False
        checkpoints.addHandler(logging.StreamHandler())
    uvicorn.run(
        app, fd=options.socket_fd, access_log=False, log_level="warning", server_header=False, timeout_keep_alive=5
    )


if __name__ == "__main__":
    main()
