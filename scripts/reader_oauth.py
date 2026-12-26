"""Pre-registered TEST observer. No dynamic enrollment or owner credentials."""

import base64
import json
import logging
import os
import re
import stat
from dataclasses import dataclass, field
from hashlib import sha256
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit

from mcp.shared.auth import OAuthClientInformationFull
from starlette.datastructures import MutableHeaders
from starlette.requests import Request
from starlette.responses import JSONResponse

READER = "external-reader"
PREFIX = "sg-reader-"
SCOPE = "dot:test"
# Only the owner-approved full URI is registered. This checks its origin and
# structure, never authorizes a request by host or prefix.
GOOGLE_URI = re.compile(
    r"https://oauth-redirect(?:-sandbox|-test)?\.googleusercontent\.com/[ra]/[A-Za-z0-9_-][A-Za-z0-9._~-]{0,255}"
)
MAX_BODY = 65536
CHATGPT_URI = re.compile(
    r"https://chatgpt\.com/(?:connector_platform_oauth_redirect|connector/oauth/[A-Za-z0-9_-]{12,120})"
)


def permitted_callback(uri):
    return CHATGPT_URI.fullmatch(str(uri)) is not None


def unique(items):
    data = dict(items)
    if len(items) != len(data):
        raise ValueError("Duplicate field")
    return data


def private_credential(path):
    # LoadCredential is a private regular file. Do not accept a CLI secret.
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
        info = os.fstat(f.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
            or info.st_size > MAX_BODY
        ):
            raise ValueError("Expected private reader credential")
        return json.loads(f.read(), object_pairs_hook=unique)


@dataclass(frozen=True)
class Reader:
    client: OAuthClientInformationFull = field(repr=False)
    callback: str
    pairing: dict = field(repr=False)
    services: tuple
    namespace: str = field(repr=False)

    @property
    def origin(self):
        return "https://" + urlsplit(self.callback).netloc


def registration(config, credential, profiles, cases, reserved):
    """Bind one authenticated reader to one independently approved profile."""
    entries = [key for key in profiles if key[0] == READER or key[1].startswith(PREFIX)]
    if "reader" not in config and credential is None and not entries:
        return None
    spec = config.get("reader")
    if (
        not isinstance(spec, dict)
        or set(spec) != {"client_id", "redirect_uri", "token_endpoint_auth_method"}
        or not isinstance(credential, dict)
        or set(credential) != {"client_id", "client_secret", "pairing_sha256", "expires_at"}
    ):
        raise ValueError("Incomplete reader registration")
    identifier = spec["client_id"]
    callback = spec["redirect_uri"]
    secret = credential["client_secret"]
    pair = credential["pairing_sha256"]
    if (
        not re.fullmatch(PREFIX + r"[a-z0-9_-]{8,64}", identifier)
        or entries != [(READER, identifier)]
        or credential["client_id"] != identifier
        or not GOOGLE_URI.fullmatch(callback)
        or spec["token_endpoint_auth_method"] not in {"client_secret_basic", "client_secret_post"}
        or not re.fullmatch(r"[A-Za-z0-9_-]{43,128}", secret)
        # Keep the SDK's 64-hex Dot registration and owner secrets out of this credential.
        or re.fullmatch(r"[0-9a-f]{64}", secret)
        or not re.fullmatch(r"[0-9a-f]{64}", pair)
        or type(credential["expires_at"]) is not int
        or pair in reserved
        or sha256(secret.encode()).hexdigest() in reserved | {pair}
    ):
        raise ValueError("Invalid reader registration")
    principal, services = profiles[entries[0]]
    if (
        sum(actor == principal for actor, _ in profiles.values()) != 1
        or not set(services) <= set(cases)
        or any(set(rights) - {"read", "evidence"} for rights in services.values())
    ):
        raise ValueError("Reader requires unique TEST read permissions")
    client = OAuthClientInformationFull(
        client_id=identifier,
        client_secret=secret,
        redirect_uris=[callback],
        token_endpoint_auth_method=spec["token_endpoint_auth_method"],
        scope=SCOPE,
    )
    # Separate kinds are invisible to older Dot-only binaries on rollback.
    # A change of client, secret, callback or grants requires new consent.
    binding = json.dumps([spec, secret, principal, services], sort_keys=True)
    return Reader(
        client,
        callback,
        {"sha256": pair, "expires_at": credential["expires_at"]},
        tuple(sorted(services)),
        "reader-" + sha256(binding.encode()).hexdigest() + "-",
    )


def basic_id(header):
    scheme, _, encoded = header.partition(" ")
    if scheme != "Basic":
        raise ValueError
    login, sep, _ = base64.b64decode(encoded, validate=True).decode().partition(":")
    if not sep:
        raise ValueError
    return unquote(login)


def exchange_reporter(send):
    log = logging.getLogger("statground.reader")
    log.info("reader.exchange_requested")

    async def report(message):
        if message["type"] == "http.response.start":
            label = {200: "reader.exchanged", 400: "reader.grant_rejected", 401: "reader.client_rejected"}
            log.info(label.get(message["status"], "reader.token_error"))
        await send(message)

    return report


class OAuthParameters:
    """Validate raw fields before SDK URL normalization and resource omission."""

    def __init__(self, app, oauth, path):
        self.path = path
        self.app = app
        self.oauth = oauth

    def check(self, path, data, headers):
        reader = self.oauth.reader
        if "resource" in data and data["resource"] != self.oauth.resource:
            raise ValueError
        if len(headers.getlist("authorization")) > 1:
            raise ValueError
        auth = headers.get("authorization")
        if auth and path in {"/token", "/revoke"}:
            # The SDK requires a form client_id even for Basic authentication.
            identifier = basic_id(auth)
            if data.setdefault("client_id", identifier) != identifier or data.get("client_secret"):
                raise ValueError
            if path == "/revoke":
                data["client_secret"] = ""
        if reader is None or data.get("client_id") != reader.client.client_id:
            if "redirect_uri" in data and not permitted_callback(data["redirect_uri"]):
                raise ValueError
            return
        if path == "/revoke":
            return
        if path == "/token":
            # Fixed labels only. Distinguish provider compatibility failures without
            # exposing the identity, actual parameters or any credential.
            log = logging.getLogger("statground.reader")
            if (auth is not None) != (reader.client.token_endpoint_auth_method == "client_secret_basic"):
                log.info("reader.method_mismatch")
            if "resource" not in data:
                log.info("reader.missing_resource")
            if data.get("grant_type") == "authorization_code" and data.get("redirect_uri") != reader.callback:
                log.info("reader.redirect_mismatch")
        if data.get("resource") != self.oauth.resource or data.get("scope", SCOPE) != SCOPE:
            raise ValueError
        if (path == "/authorize" or data.get("grant_type") == "authorization_code") and data.get(
            "redirect_uri"
        ) != reader.callback:
            raise ValueError
        if path == "/authorize":
            if (
                not data.get("state")
                or data.get("scope") != SCOPE
                or data.get("code_challenge_method") != "S256"
                or not re.fullmatch(r"[a-zA-Z0-9_-]{43}", data.get("code_challenge", ""))
            ):
                raise ValueError
        elif data.get("grant_type") == "authorization_code" and not re.fullmatch(
            r"[a-zA-Z0-9._~-]{43,128}", data.get("code_verifier", "")
        ):
            raise ValueError

    async def __call__(self, scope, receive, send):
        # Installed on the exact SDK routes, inside their routing boundary.
        request = Request(scope, receive)
        if request.method not in {"GET", "POST"}:
            return await self.app(scope, receive, send)
        try:
            if request.method == "GET":
                self.check(self.path, unique(request.query_params.multi_items()), request.headers)
            else:
                raw = bytearray()
                async for chunk in request.stream():
                    raw.extend(chunk)
                    if len(raw) > MAX_BODY:
                        raise ValueError
                if self.path == "/register":
                    registration = json.loads(raw, object_pairs_hook=unique)
                    uris = registration.get("redirect_uris") if isinstance(registration, dict) else None
                    if not isinstance(uris, list) or len(uris) != 1 or not permitted_callback(uris[0]):
                        raise ValueError
                    body = bytes(raw)
                else:
                    if (
                        request.headers.get("content-type", "").split(";")[0].strip().lower()
                        != "application/x-www-form-urlencoded"
                    ):
                        raise ValueError
                    data = unique(
                        parse_qsl(raw.decode(), keep_blank_values=True, errors="strict", max_num_fields=64)
                    )
                    reader = self.oauth.reader
                    if (
                        self.path == "/token"
                        and reader
                        and (
                            data.get("client_id") == reader.client.client_id
                            or data.get("redirect_uri") == reader.callback
                        )
                    ):
                        send = exchange_reporter(send)
                    self.check(self.path, data, request.headers)
                    body = urlencode(data).encode()
        except ValueError:
            reason = "invalid_redirect_uri" if self.path == "/register" else "invalid_request"
            error = JSONResponse({"error": reason}, 400, headers={"Cache-Control": "no-store"})
            return await error(scope, receive, send)
        if request.method == "GET":
            return await self.app(scope, receive, send)
        MutableHeaders(scope=scope)["content-length"] = str(len(body))
        delivered = False

        async def replay():
            nonlocal delivered
            if delivered:
                return await receive()
            delivered = True
            return {"type": "http.request", "body": body}

        return await self.app(scope, replay, send)
