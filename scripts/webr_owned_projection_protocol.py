"""Signed handoff for projecting an already registered editorial Notebook."""

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile
from uuid import NAMESPACE_URL, uuid5

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

SCHEMA = "webr.owned-notebook-projection.v1"
COMMUNITY_CDN_SCHEMA = "webr.owned-community-cdn.v1"
COMMUNITY_EXPORT_FILES = ("loader-receipt.json", "candidate-cdn-projection.json", "candidate-public-rows.jsonl")
PUBLIC_KEY = "60a00f32de709efb1783d6d455dc25896b19487b32a1bfdd5fd38914ef7e08e9"
ORIGINS = ("https://testgo.web-r.org", "https://www.web-r.org", "https://web-r.org")
NOTEBOOK_FIELDS = ("title", "description", "data_markdown", "data_rcode", "data_rcode_result",
                   "data_rpackage", "data_meta")
SLUG = re.compile(r"\d{4}-\d{2}-\d{2}-[a-z0-9]+(?:-[a-z0-9]+)*")
HEAD = re.compile(r"[0-9a-f]{40}")
HASH = re.compile(r"[0-9a-f]{64}")
GENERATION = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{6}")
MAX_HANDOFF = 32 << 10
MAX_PUBLIC_BYTES = 45 << 20


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def sha(body):
    return hashlib.sha256(body).hexdigest()


def identity(slug):
    return str(uuid5(NAMESPACE_URL, "https://github.com/statground/web-r_contents/notebooks/" + slug))


def exact_fields(doc, fields):
    if type(doc) is not dict or set(doc) != set(fields):
        raise ValueError("projection fields differ")


def signed(private, operation, article, handoff=None):
    body = {"schema": SCHEMA, "operation": operation, "article": article, "handoff": handoff}
    return canonical({**body, "signature": private.sign(canonical(body)).hex()})


def sign_community_cdn(private, stage, handoff):
    body = {"schema": COMMUNITY_CDN_SCHEMA, "stage_job_id": stage["stage_job_id"],
            "stage_receipt_sha256": stage["stage_receipt_sha256"], "parent_sha256": stage["parent_sha256"],
            "handoff": handoff}
    return canonical({**body, "signature": private.sign(canonical(body)).hex()})


def community_cdn_message(raw):
    if not 0 < len(raw) <= MAX_HANDOFF:
        raise ValueError("Community CDN handoff size differs")
    record = json.loads(raw)
    exact_fields(record, ("schema", "stage_job_id", "stage_receipt_sha256", "parent_sha256", "handoff", "signature"))
    exact_fields(record["handoff"], ("generation", "cdn_commit", "proof_sha256", "loader_receipt_sha256"))
    handoff = record["handoff"]
    if (canonical(record) != raw or record["schema"] != COMMUNITY_CDN_SCHEMA
            or not all(HASH.fullmatch(record[k]) for k in ("stage_job_id", "stage_receipt_sha256", "parent_sha256"))
            or not GENERATION.fullmatch(handoff["generation"]) or not HEAD.fullmatch(handoff["cdn_commit"])
            or not all(HASH.fullmatch(handoff[k]) for k in ("proof_sha256", "loader_receipt_sha256"))
            or not re.fullmatch(r"[0-9a-f]{128}", record["signature"])):
        raise ValueError("Community CDN handoff identity differs")
    return record


def verify_community_cdn(raw, public_key):
    record = community_cdn_message(raw)
    signature = bytes.fromhex(record.pop("signature"))
    Ed25519PublicKey.from_public_bytes(public_key).verify(signature, canonical(record))
    return record


def verify(raw, public_key=PUBLIC_KEY):
    if not 0 < len(raw) <= MAX_HANDOFF:
        raise ValueError("projection request size differs")
    record = json.loads(raw)
    exact_fields(record, ("schema", "operation", "article", "handoff", "signature"))
    if canonical(record) != raw:
        raise ValueError("projection request serialization differs")
    signature = record.pop("signature")
    Ed25519PublicKey.from_public_bytes(bytes.fromhex(public_key)).verify(bytes.fromhex(signature), canonical(record))
    article = record["article"]
    exact_fields(article, ("job_id", "slug", "uuid", "commit", "artifact_sha256", "manifest_sha256",
                           "document_sha256", "rendered_sha256", "published_at"))
    if (record["schema"] != SCHEMA or len(article["slug"]) > 128 or not SLUG.fullmatch(article["slug"])
            or article["uuid"] != identity(article["slug"]) or not HEAD.fullmatch(article["commit"])
            or article["published_at"] != article["slug"][:10] + "T09:30:00+09:00"
            or not all(HASH.fullmatch(article[name]) for name in ("job_id", "artifact_sha256", "manifest_sha256",
                                                                 "document_sha256", "rendered_sha256"))):
        raise ValueError("projection article identity differs")
    action, handoff = record["operation"], record["handoff"]
    if action == "load" and handoff is None:
        return record
    exact_fields(handoff, ("generation", "cdn_commit", "proof_sha256", "loader_receipt_sha256"))
    if (action != "publish" or not GENERATION.fullmatch(handoff["generation"])
            or not HEAD.fullmatch(handoff["cdn_commit"]) or not HASH.fullmatch(handoff["proof_sha256"])
            or not HASH.fullmatch(handoff["loader_receipt_sha256"])):
        raise ValueError("projection handoff identity differs")
    return record


def read_bounded(path: Path, limit, owner=None):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(stream.fileno())
        if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or not 0 < before.st_size <= limit
                or owner is not None and (before.st_uid != owner or before.st_mode & 0o077)):
            raise ValueError("projection file identity differs")
        body = stream.read(limit + 1)
        after = os.fstat(stream.fileno())
    if (len(body) != before.st_size or (before.st_mtime_ns, before.st_ctime_ns, before.st_size)
            != (after.st_mtime_ns, after.st_ctime_ns, after.st_size)):
        raise ValueError("projection file changed during read")
    return body


def save(path, body, *, owner=None, mode=0o600):
    descriptor, name = tempfile.mkstemp(prefix=".projection-", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            if owner is not None:
                os.fchown(stream.fileno(), *owner)
            os.fchmod(stream.fileno(), mode)
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        temporary.unlink(missing_ok=True)
