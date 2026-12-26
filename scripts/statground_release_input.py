"""Statground editorial owner boundary. Never import signing material from a selection."""

import re
import sqlite3
import unicodedata
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from urllib.parse import urlsplit
from uuid import UUID

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from editorial_evidence import Invalid, instant, preview, require, validate
from owned_publication import (
    HEX,
    ID,
    canonical,
    digest,
    matches,
    private_path,
    verify_receipt,
)
from statground_editorial import ENV, KIND, head, lookup


def now():
    return datetime.now(timezone.utc)  # noqa: UP017 - owner runs Python 3.10


def identity(value):
    parsed = UUID(value)
    require(parsed.version == 7 and str(parsed) == value, "invalid_identity")
    return value


@contextmanager
def journal(owner):
    # Never instantiate Jobs here. Its constructor bootstraps a TEST DB.
    path = private_path(private_path(owner, directory=True) / "jobs.sqlite3")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        yield db


class Authority:
    """An offline owner provisioned trust store. Role bindings never come from MCP."""

    def __init__(self, environment, review, principals):
        require(environment in ("simulation", "production"), "environment")
        self.environment = environment
        self.review = review
        self.principals = principals
        require(
            set(review) == {"reviewer", "verifier"}
            and len(set(review.values())) == 2
            and all(len(k) == 32 for k in review.values()),
            "review_keys",
        )
        require(
            set(principals) == {"curator", "preview", "release", "withdraw"}, "roles"
        )
        actors = [value["actor"] for value in principals.values()]
        keys = [bytes.fromhex(value["public_key"]) for value in principals.values()]
        require(
            all(matches(ID, v) for v in actors)
            and len(set(actors)) == 4
            and len(set(keys + list(review.values()))) == 6
            and all(len(k) == 32 for k in keys),
            "roles",
        )

    def verify(self, role, subject, receipt, after, excluded):
        binding = self.principals[role]
        require(
            set(receipt) == {"actor", "at", "signature"}
            and receipt["actor"] == binding["actor"]
            and receipt["actor"] not in excluded,
            "role_conflict",
        )
        at = instant(receipt["at"])
        require(after <= at <= now(), "invalid_receipt_time")
        key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(binding["public_key"]))
        try:
            key.verify(
                bytes.fromhex(receipt["signature"]),
                message(self.environment, role, subject, receipt),
            )
        except InvalidSignature:
            raise Invalid("invalid_decision") from None
        return at


def message(environment, role, subject, receipt):
    return canonical(
        [
            "statground.editorial.decision.v1",
            environment,
            role,
            subject,
            receipt["actor"],
            receipt["at"],
        ]
    )


def approved(db, authority, job_id, receipts, *, current=True):
    """Check real detached Goal 6 signatures. Review.history keeps only their verified bodies."""
    require(matches(HEX, job_id) and len(receipts) == 2, "receipts_required")
    job = lookup(db, job_id)
    require(
        job and job["state"] == "test_verified" and not job["reason"], "not_verified"
    )
    request, record = job["request"], job["receipt"]
    package, summary = record["package"], record["summary"]
    require(
        request["service"] == "statground"
        and request["job_type"] == KIND
        and request["environment"] == ENV
        and digest(canonical(package)) == request["sha256"]
        and summary["approval"] == "approved"
        and summary["preview"] == "verified"
        and not summary["missing"]
        and not summary["stale"]
        and summary["editorial_state"] in ("test_verified", "published_shadow"),
        "not_approved",
    )
    if current:
        require(head(db, "draft:" + request["target"])[0] == job_id, "superseded")
    draft, catalog = validate(package["draft"], package["catalog"], now())
    require(
        draft.key == request["target"]
        and draft.source_revision(catalog) == summary["source_revision"]
        and draft.parent == summary["parent"]
        and draft.language == summary["language"]
        and draft.kind == summary["kind"]
        and set(draft.translations) == set(draft.targets)
        and set(summary["translations"]) == set(draft.targets),
        "revision_conflict",
    )
    identity(summary["content_id"])
    identity(summary["revision"])
    for lang, copy in draft.translations.items():
        item = summary["translations"][lang]
        identity(item["revision"])
        require(
            item["source_revision"] == summary["source_revision"]
            and item["digest"]
            == digest(canonical(copy.model_dump(exclude={"parent"}))),
            "stale_translation",
        )
    views = {
        lang: preview(draft, catalog, lang) for lang in (draft.language, *draft.targets)
    }
    require(
        views == record["views"]
        and summary["generation"] == digest(canonical([package, views])),
        "preview_mismatch",
    )
    actors = {record["submitted_by"]}
    last = instant(summary["modified_at"])
    for stage, role, signed in zip(
        ("approve", "preview"), ("reviewer", "verifier"), receipts
    ):
        body = verify_receipt(authority.review[role], signed)
        evidence = body["evidence"]
        require(
            body in record["history"]
            and body["stage"] == stage
            and body["request"] == request
            and body["job_id"] == job_id
            and evidence["environment"] == ENV
            and evidence["revision"] == summary["revision"]
            and evidence["actor"] not in actors
            and last <= instant(body["observed_at"]) <= now(),
            "invalid_review",
        )
        actors.add(evidence["actor"])
        last = instant(body["observed_at"])
    live = authority.environment == "production"
    require(catalog.origin == ("reviewed" if live else "synthetic"), "origin_forbidden")
    for k in draft.sources:
        source = catalog.sources[k]
        if live:
            # Google storage/redistribution is not cleared. Never publish raw offer links.
            require(
                source.rights == "redistributable"
                and urlsplit(source.url).hostname != "books.google.com"
                and source.provider.lower() not in ("adpick", "google_books"),
                "no_redistribution",
            )
    return job, draft, catalog, actors


# The mandatory human curator checks context, privacy and semantic equivalence as well.
UNSAFE = re.compile(
    r"@|(?:https?|javascript|data):|\b(?:select|insert|union|update|delete|alter|drop|system|internal|"
    r"localhost|password|bearer|credentials?|secret|token|api[_-]?key|dsn|clickhouse|tidb)\b|"
    r"ignore.{0,40}instructions?|system prompt|이전.{0,18}지시.{0,12}무시|"
    r"(?:\d{2,3}[- .]\d{3,4}[- .]\d{4})|(?:\d{6}-\d{7})",
    re.IGNORECASE,
)


def projected(job, draft, catalog, approved_at, publish_at):
    """Allowlist L3 fields. No actor, journal, raw source payload or free-form embed."""
    s = job["receipt"]["summary"]
    copies = {}
    for lang, copy in {draft.language: draft.original, **draft.translations}.items():
        copies[lang] = dict(
            copy.model_dump(exclude={"parent", "source_revision"}),
            revision=s["translations"].get(lang, {}).get("revision", s["revision"]),
        )
    sources = []
    for k in draft.sources:
        source = catalog.sources[k]
        row = source.model_dump(
            include={
                "title",
                "url",
                "provider",
                "language",
                "observed_at",
                "revision",
                "kind",
            }
        )
        if source.kind == "product" or urlsplit(source.url).hostname in (
            "www.kurly.com",
            "item.gmarket.co.kr",
        ):
            row["url"] = None
        sources.append(dict(row, id=k))
    links = [
        catalog.related[k].model_dump(exclude={"visibility"}) for k in draft.related
    ]
    assets = [catalog.assets[k].model_dump(exclude={"checked"}) for k in draft.assets]
    result = (
        catalog.results[draft.claim.result_id].model_dump(exclude={"verified"})
        if draft.claim
        else None
    )
    item = {
        "id": s["content_id"],
        "revision": s["revision"],
        "original": draft.language,
        "source_revision": s["source_revision"],
        "kind": draft.kind,
        "category": draft.category,
        "tags": draft.tags,
        "created": s["created_at"],
        "modified": s["modified_at"],
        "approved": approved_at,
        "published": publish_at,
        "copies": copies,
        "sources": sources,
        "related": links,
        "assets": assets,
        "entities": [v.model_dump() for v in draft.entities],
        "result": result,
        "figure": draft.figure,
    }

    def safe(x):
        if isinstance(x, dict):
            for key, value in x.items():
                if key != "url":
                    safe(value)
                elif value:
                    safe(urlsplit(value).path)
        elif isinstance(x, list):
            for value in x:
                safe(value)
        elif isinstance(x, str):
            if re.fullmatch(
                r"[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
                x,
            ):
                return
            require(
                not UNSAFE.search(unicodedata.normalize("NFKC", x)),
                "private_or_unsafe_text",
            )

    safe(item)
    return item
