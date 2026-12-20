"""Register verified Web-R editorial Notebooks and reconcile public visibility."""

import argparse
from datetime import datetime
import fcntl
import hashlib
from html import unescape
from html.parser import HTMLParser
from io import BytesIO
import json
from pathlib import Path
import re
import subprocess
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from uuid import NAMESPACE_URL, uuid5
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile
from zoneinfo import ZoneInfo

from generate_webr_notebook_daily import (
    NOTEBOOK_BOT_UUID, clickhouse_json_each_row, insert_json_each_row, load_env, quote_clickhouse_string,
)


from r_ecosystem_locales import SUPPORTED_LANGUAGES


SOURCE = "statground/web-r_contents"
BRANCH = "verified-notebook-publication"
READY = "publication/verified/notebooks/"
REQUESTS = "publication/testgo/notebooks/"
OWNED_REQUESTS = "publication/owned-verified/notebooks/"
OWNED_LOCALE_REQUESTS = "publication/owned-verified/notebook-locales/"
TABLE = "webr_webr.notebook"
MAX_BYTES = 8 << 20
ID = re.compile(r"\d{4}-\d{2}-\d{2}-[a-z0-9]+(?:-[a-z0-9]+)*")
SHA = re.compile("[a-f0-9]{40}")
SHA256 = re.compile("[a-f0-9]{64}")
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
FIELDS = ("data_markdown", "data_rcode", "data_rcode_result", "data_rpackage", "data_meta")
IDENTITY_FIELDS = ("uuid", "uuid_share", "uuid_user", "active", "share", "title", "description")
NOTEBOOK_COLUMNS = (
    *IDENTITY_FIELDS, "created_at", "created_log", "updated_at", "updated_log",
    "favoriate", "favoriate_at", "data_data", *FIELDS,
)
LOCALE_SCHEMA = "webr.editorial-notebook-locales.v1"
LOCALE_OPERATION = "locale_backfill"
LOCALE_BASE = "original_notebook_sha256"
PREVIOUS_LOCALES = "previous_locales_sha256"
NOTEBOOK_SOURCE_FIELDS = ("title", "description", *FIELDS[:-1])
LOCALE_REVIEW_REF = re.compile(r"refs/heads/(?:codex|dot)/[a-z0-9][a-z0-9-]*(?:/[a-z0-9][a-z0-9-]*)*")
KST = ZoneInfo("Asia/Seoul")
PUBLIC_ORIGINS = ("https://www.web-r.org", "https://web-r.org")
PUBLIC_CANONICAL = PUBLIC_ORIGINS[0]
TESTGO = "https://testgo.web-r.org"
SITEMAP_NAMESPACE = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
XHTML_LINK = "{http://www.w3.org/1999/xhtml}link"
MAX_SITEMAP_BYTES = 50 << 20
OWNED_REQUEST = {
    "schema": "webr.owned-notebook-one-use.v1",
    "id": "2026-12-14-us-cpi-grocery-gap",
    "commit": "1ebb6a2d0f4c2dba272946869d3ccb1cce3258a3",
    "pr": 5,
    "archive_sha256": "d507ad31f6272d95b8d78af2292e6792c2ba0b9eb689c41d7be6837fc32eb484",
    "document_sha256": "61a7b4efe89e62d3b2c3e142b1ef541076b5f22905d2be7c70603ed24f30238b",
    "manifest_sha256": "213a16caa96a9f554886886366f018a685e7aed78533b691a6f08b7f4b05bb94",
    "published_at": "2026-12-14T09:30:00+09:00",
}
OWNED_PUBLIC_KEY = "2b59cd6a019edd77aafb3eb19d9b016e7173f398e6e62416499452c358edb4d0"
OWNED_UUID = "3962ec12-cf13-5f15-9d0b-90cefe137020"
OWNED_SCHEMA = "webr.owned-notebook.v1"
OWNED_SCHEMAS = {OWNED_SCHEMA, OWNED_REQUEST["schema"]}
OWNED_SERVER_PUBLIC_KEY = "60a00f32de709efb1783d6d455dc25896b19487b32a1bfdd5fd38914ef7e08e9"
OWNED_CHECKS = ["list", "title_search", "detail", "r_output", "sitemap"]


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def bounded_entry(archive, name):
    entry = archive.getinfo(name)
    if entry.file_size > MAX_BYTES or archive.namelist().count(name) != 1:
        raise ValueError(f"invalid publication entry: {name}")
    return archive.read(entry)


def notebook_identity(slug):
    return str(uuid5(NAMESPACE_URL, f"https://github.com/{SOURCE}/notebooks/{slug}"))


def owned_request_path(request):
    root = OWNED_LOCALE_REQUESTS if request.get("operation") == LOCALE_OPERATION else OWNED_REQUESTS
    return root + request["id"] + ".json"


def check_owned_proof(request, slug, proof):
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    if request["schema"] == OWNED_SCHEMA:
        hashes = {"archive_sha256", "document_sha256", "manifest_sha256", "job_id"}
        fields = hashes | {"schema", "id", "pr", "commit", "published_at"}
        if request.get("operation") == LOCALE_OPERATION:
            hashes.update((LOCALE_BASE, PREVIOUS_LOCALES))
            fields = fields | hashes | {"operation", "original_head", "review_ref"}
            if not SHA.fullmatch(request.get("original_head", "")) or not LOCALE_REVIEW_REF.fullmatch(request.get("review_ref", "")):
                raise ValueError("invalid existing Notebook locale source references")
        if (set(request) != fields
                or request["id"] != slug or not ID.fullmatch(slug) or not SHA.fullmatch(request["commit"])
                or type(request["pr"]) is not int or request["pr"] < 1
                or request["published_at"] != slug[:10] + "T09:30:00+09:00"
                or any(not SHA256.fullmatch(request[name]) for name in hashes)):
            raise ValueError("invalid owned Notebook request")
        public_key, identity = OWNED_SERVER_PUBLIC_KEY, notebook_identity(slug)
    else:
        if request != OWNED_REQUEST or slug != OWNED_REQUEST["id"]:
            raise ValueError("request falls outside the approved one-use Notebook publication")
        public_key, identity = OWNED_PUBLIC_KEY, OWNED_UUID
    signature = bytes.fromhex(proof["signature"])
    evidence = {key: value for key, value in proof.items() if key != "signature"}
    try:
        Ed25519PublicKey.from_public_bytes(bytes.fromhex(public_key)).verify(
            signature, encode(evidence).encode("utf-8"),
        )
    except InvalidSignature:
        raise ValueError("invalid signed Notebook testgo proof") from None
    if (proof["schema"] != "webr.owned-notebook-testgo-proof.v1"
            or proof["request"] != request or proof["scope"] != "live-test"
            or proof["url"] != f"{TESTGO}/webr/notebook/view/{identity}/"
            or proof["checks"] != OWNED_CHECKS
            or not SHA256.fullmatch(proof["test_receipt_sha256"])
            or datetime.fromisoformat(proof["verified_at"]) < datetime.fromisoformat(request["published_at"])):
        raise ValueError("signed Notebook testgo proof differs from approved publication")


def check_owned_manifest(request, manifest_bytes):
    manifest = json.loads(manifest_bytes)
    if (hashlib.sha256(manifest_bytes).hexdigest() != request["manifest_sha256"]
            or manifest["schema"] != "owned-publication.artifact.v1" or manifest["repository"] != SOURCE
            or manifest["request_hash"] != request["job_id"] or manifest["commit_sha"] != request["commit"]
            or manifest["archive_root"] != request["id"] or manifest["artifact_sha256"] != request["archive_sha256"]
            or manifest["files"]["notebook-document.json"] != request["document_sha256"]):
        raise ValueError("owned Notebook execution manifest differs from signed testgo proof")


def load_bundle(data, slug):
    if not ID.fullmatch(slug) or len(data) > MAX_BYTES:
        raise ValueError("invalid Notebook identity or oversized bundle")
    date = datetime.fromisoformat(slug[:10]).date()
    with ZipFile(BytesIO(data)) as bundle:
        prefix = slug + "/"
        request = json.loads(bounded_entry(bundle, prefix + "request.json"))
        compiled = json.loads(bounded_entry(bundle, prefix + "compiled.json"))
        prepared = json.loads(bounded_entry(bundle, prefix + "notebook-document.json"))
        preview_bytes = bounded_entry(bundle, prefix + "preview.zip")
        owned = request["schema"] in OWNED_SCHEMAS
        if owned:
            check_owned_proof(request, slug, json.loads(bounded_entry(bundle, prefix + "owned-testgo-proof.json")))
        if request["schema"] == OWNED_SCHEMA:
            check_owned_manifest(request, bounded_entry(bundle, prefix + "owned-manifest.json"))
    if not owned and (request["schema"] != "webr.testgo-notebook-request.v1" or request["id"] != slug
            or not SHA.fullmatch(request["commit"]) or any(
                type(request[k]) is not int or request[k] < 1 for k in ("pr", "run", "artifact"))):
        raise ValueError("missing immutable Notebook source provenance")
    if hashlib.sha256(preview_bytes).hexdigest() != request["archive_sha256"]:
        raise ValueError("Notebook preview ZIP does not match the approved request")
    with ZipFile(BytesIO(preview_bytes)) as preview:
        document = bounded_entry(preview, prefix + "notebook-document.json")
        if hashlib.sha256(document).hexdigest() != request["document_sha256"]:
            raise ValueError("Notebook document does not match the approved request")
        if json.loads(bounded_entry(preview, prefix + "input.json")) != compiled:
            raise ValueError("Notebook manuscript differs from the preview inputs")
        results = json.loads(bounded_entry(preview, prefix + "result.json"))["r_results"]
    original = json.loads(document)
    published = datetime.fromisoformat(request["published_at"])
    expected = {**original, "description": compiled["description"], "created_at": published.isoformat()}
    if (prepared != expected or original["schema"] != "webr.editorial-preview.v1"
            or original["id"] != slug or compiled["id"] != slug or original["title"] != compiled["title"]
            or published.tzinfo is None or published.astimezone(KST).date() != date
            or original["data_meta"]["version"] != "split-v1"):
        raise ValueError("Notebook reader document differs from its approved source")
    if original["data_meta"].get("editorial_locales") != compiled.get("locales"):
        raise ValueError("Notebook localized text differs from the compiled manuscript")
    for mode, key in (("markdown", "data_markdown"), ("r", "data_rcode")):
        expected_cells = [{"id": cell["id"], "source": cell["source"]}
                          for cell in compiled["cells"] if cell["mode"] == mode]
        if original[key] != expected_cells:
            raise ValueError(f"Notebook {mode} cells differ from the manuscript")
    expected_outputs = {r["id"]: r["output"] for r in results if r["id"] != 0}
    outputs = original["data_rcode_result"]
    if ({cell["id"]: cell["output"] for cell in outputs} != expected_outputs
            or len(outputs) != len(expected_outputs)
            or original["data_rpackage"] != compiled["required_packages"]):
        raise ValueError("Notebook execution output or package list changed")
    return request, prepared, published.astimezone(KST)


def native_row(request, document, published):
    slug = request["id"]
    identity = notebook_identity(slug)
    timestamp = published.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    provenance = {"action": "publish_webr_editorial_notebook", "source_repo": SOURCE,
                  "editorial_id": slug, "source_commit": request["commit"],
                  "document_sha256": request["document_sha256"]}
    if request["schema"] in OWNED_SCHEMAS:
        provenance.update(owned_archive_sha256=request["archive_sha256"],
                          owned_manifest_sha256=request["manifest_sha256"])
        if request["schema"] == OWNED_SCHEMA:
            provenance["owned_job_id"] = request["job_id"]
    else:
        provenance["artifact_id"] = request["artifact"]
    updated = provenance
    if request.get("operation") == LOCALE_OPERATION:
        updated = {**provenance, **{field: request[field] for field in (LOCALE_BASE, PREVIOUS_LOCALES, "original_head")}}
    return {"uuid": identity, "uuid_share": identity, "uuid_user": NOTEBOOK_BOT_UUID,
            "active": 1, "share": 1, "title": document["title"], "description": document["description"],
            "created_at": timestamp, "updated_at": timestamp, "created_log": encode(provenance),
            "updated_log": encode(updated), "favoriate": 0, "favoriate_at": None, "data_data": "[]",
            **{key: encode(document[key]) for key in FIELDS}}


def readback(env, row):
    identity = row["uuid"]
    existing = clickhouse_json_each_row(env, f"""
SELECT toString(uuid) AS uuid, toString(uuid_share) AS uuid_share, toString(uuid_user) AS uuid_user,
       active, share, title, description, data_markdown, data_rcode, data_rcode_result, data_rpackage, data_meta
  FROM {TABLE} AS n
 WHERE n.uuid = toUUID('{identity}') OR n.uuid_share = toUUID('{identity}')
 LIMIT 2
 FORMAT JSONEachRow
""")
    if not existing:
        return False
    if len(existing) != 1 or any(row[k] != value for k, value in existing[0].items()):
        raise ValueError("the stable Notebook identity has a conflicting or duplicate native record")
    return True


def current_revision_sql(identity):
    if not UUID.fullmatch(identity):
        raise ValueError("invalid native Notebook identity")
    columns = ", ".join(NOTEBOOK_COLUMNS)
    return f"""
SELECT {columns}, count() OVER () AS current_count,
       lower(hex(SHA256(toJSONString(tuple({columns}))))) AS revision_sha256
  FROM (
    SELECT {columns}, dense_rank() OVER (
        PARTITION BY uuid ORDER BY coalesce(updated_at, created_at) DESC NULLS LAST
    ) AS revision_rank
      FROM {TABLE}
     WHERE uuid = toUUID('{identity}') OR uuid_share = toUUID('{identity}')
  )
 WHERE revision_rank = 1
"""


def current_revision(env, identity):
    existing = clickhouse_json_each_row(env, f"""
SELECT toString(uuid) AS uuid, toString(uuid_share) AS uuid_share, toString(uuid_user) AS uuid_user,
       active, share, title, description, data_markdown, data_rcode, data_rcode_result,
       data_rpackage, data_meta, created_at, created_log, updated_log, revision_sha256
  FROM ({current_revision_sql(identity)})
 LIMIT 2
 FORMAT JSONEachRow
""")
    if not existing:
        return None
    if len(existing) != 1 or existing[0]["uuid"] != identity:
        raise ValueError("the stable Notebook identity has a conflicting or duplicate native record")
    return existing[0]


def same_native_source(existing, row):
    return (all(existing[field] == row[field] for field in IDENTITY_FIELDS)
            and all(json.loads(existing[field]) == json.loads(row[field]) for field in FIELDS[:-1]))


def notebook_source_sha256(record):
    source = {field: record[field] for field in NOTEBOOK_SOURCE_FIELDS}
    for field in FIELDS[:-1]:
        if isinstance(source[field], str):
            source[field] = json.loads(source[field])
    return hashlib.sha256(json.dumps(source, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def notebook_locales_sha256(record):
    metadata = record["data_meta"]
    if isinstance(metadata, str):
        metadata = json.loads(metadata)
    payload = json.dumps(metadata.get("editorial_locales"), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def locale_revision_ready(existing, row):
    original = json.loads(existing["data_meta"])
    candidate = json.loads(row["data_meta"])
    previous = original.pop("editorial_locales", None)
    editions = candidate.pop("editorial_locales", None)
    created_log = json.loads(existing["created_log"] or "{}")
    published_log = json.loads(row["created_log"])
    if (not existing["created_at"] or created_log.get("action") != "publish_webr_editorial_notebook"
            or created_log.get("source_repo") != SOURCE
            or created_log.get("editorial_id") != published_log["editorial_id"]
            or json.loads(existing["updated_log"] or "{}").get("action") == "delete"
            or original != candidate or not isinstance(editions, dict)
            or editions.get("schema") != LOCALE_SCHEMA or editions.get("source_language") not in SUPPORTED_LANGUAGES
            or not isinstance(editions.get("source_sha256"), str) or not SHA256.fullmatch(editions["source_sha256"])
            or not isinstance(editions.get("variants"), dict)
            or set(editions.get("variants", {})) != set(SUPPORTED_LANGUAGES)
            or (previous is not None and (not isinstance(previous, dict)
                                         or previous.get("source_sha256") != editions["source_sha256"]))):
        raise ValueError("the existing Notebook can only receive verified locales for the same source")


def append_locale_revision(env, row, previous):
    revision = previous["revision_sha256"]
    if not SHA256.fullmatch(revision):
        raise ValueError("invalid native Notebook revision")
    log = {**json.loads(row["updated_log"]), "action": "publish_webr_editorial_notebook_locales",
           "previous_revision_sha256": revision}
    columns = ", ".join(NOTEBOOK_COLUMNS)
    replacements = {
        "updated_at": "greatest(now64(3, 'Asia/Seoul'), coalesce(updated_at, created_at) + toIntervalMillisecond(1))",
        "updated_log": quote_clickhouse_string(encode(log)),
        "data_meta": quote_clickhouse_string(row["data_meta"]),
    }
    values = ", ".join(replacements.get(column, column) for column in NOTEBOOK_COLUMNS)
    token = hashlib.sha256(encode([row["uuid"], revision, row["data_meta"]]).encode()).hexdigest()
    # One guarded SELECT provides both the precondition and the fields to copy.
    # A lost response is reconciled from the newest row before another attempt.
    try:
        clickhouse_json_each_row({**env, "WEBR_NOTEBOOK_DAILY_READ_ATTEMPTS": "1"}, f"""
INSERT INTO {TABLE} ({columns})
SETTINGS insert_deduplicate = 1, insert_distributed_sync = 1, insert_deduplication_token = '{token}'
SELECT {values}
  FROM ({current_revision_sql(row["uuid"])})
 WHERE current_count = 1 AND revision_sha256 = '{revision}'
   AND uuid_user = toUUID('{NOTEBOOK_BOT_UUID}') AND active = 1 AND share = 1
""")
    except SystemExit:
        pass

def register_locale_revision(env, row, apply, provenance, *, test_verified):
    identity = row["uuid"]
    previous = current_revision(env, identity)
    original_sha256 = provenance[LOCALE_BASE]
    if (previous is None or notebook_source_sha256(previous) != original_sha256
            or not same_native_source(previous, row)
            or json.loads(previous["updated_log"] or "{}").get("action") == "delete"):
        raise ValueError("signed locales do not match the existing active Notebook")
    if (json.loads(previous["created_log"] or "{}").get("source_commit") != provenance["original_head"]
            or datetime.fromisoformat(previous["created_at"]) != datetime.fromisoformat(row["created_at"])):
        raise ValueError("original Notebook publication identity differs from the signed locale request")
    if json.loads(previous["data_meta"]) == json.loads(row["data_meta"]):
        return "already_registered"
    if provenance[PREVIOUS_LOCALES] != notebook_locales_sha256(previous):
        raise ValueError("signed locales refer to an older Notebook revision")
    locale_revision_ready(previous, row)
    if not apply:
        return "ready_to_localize"
    if not test_verified:
        require_testgo(row)
    append_locale_revision(env, row, previous)
    observed = current_revision(env, identity)
    if (observed is None or not same_native_source(observed, row)
            or json.loads(observed["data_meta"]) != json.loads(row["data_meta"])
            or observed["created_at"] != previous["created_at"] or observed["created_log"] != previous["created_log"]
            or json.loads(observed["updated_log"] or "{}").get("action") == "delete"):
        raise RuntimeError("Notebook locale revision did not preserve the published identity")
    return "registered"


def register(env, row, apply, *, test_verified=False):
    provenance = json.loads(row.get("updated_log", "{}"))
    if LOCALE_BASE in provenance:
        return register_locale_revision(env, row, apply, provenance, test_verified=test_verified)
    if readback(env, row):
        return "already_registered"
    if not apply:
        return "ready_to_register"
    if not test_verified:
        require_testgo(row)
    result = insert_json_each_row(env, TABLE, row)
    if not readback(env, row):
        raise RuntimeError(f"Notebook writer returned without native readback ({result.get('reason', 'unknown')})")
    return "registered"


def public_response(url, fields=None, *, limit=MAX_BYTES):
    headers = {"Cache-Control": "no-cache", "X-Statground-Synthetic-Probe": "true"}
    if fields is not None:
        target = urlsplit(url)
        headers["Origin"] = f"{target.scheme}://{target.netloc}"
    request = Request(url, data=None if fields is None else urlencode(fields).encode(), headers=headers)
    with urlopen(request, timeout=12) as response:
        if response.status != 200 or response.geturl() != url:
            raise ValueError("unexpected public Notebook response")
        body = response.read(limit + 1)
    if len(body) > limit:
        raise ValueError("oversized public Notebook response")
    return body


class NotebookHead(HTMLParser):
    def __init__(self, body):
        super().__init__(convert_charrefs=True)
        self.in_head = self.in_title = False
        self.title = []
        self.meta = {}
        self.canonical = ""
        self.feed(body.decode("utf-8"))

    def handle_starttag(self, tag, attrs):
        if tag == "head":
            self.in_head = True
        if not self.in_head:
            return
        attrs = dict(attrs)
        if tag == "title":
            self.in_title = True
        elif tag == "meta":
            self.meta[attrs.get("property") or attrs.get("name")] = attrs.get("content", "")
        elif tag == "link" and attrs.get("rel") == "canonical":
            self.canonical = attrs.get("href", "")

    def handle_endtag(self, tag):
        if tag == "title" or tag == "head":
            self.in_title = False
        if tag == "head":
            self.in_head = False

    def handle_data(self, value):
        if self.in_title:
            self.title.append(value)


def public_notebook_metadata(origin, row, path):
    head = NotebookHead(public_response(origin + path))
    locales = json.loads(row.get("data_meta", "{}")).get("editorial_locales")
    expected = locales["variants"]["ko"]["title"] if locales else row["title"]
    title = " ".join(unescape(expected).split())
    observed = " ".join("".join(head.title).split())
    description = head.meta.get("description")
    canonical_origins = (PUBLIC_CANONICAL, TESTGO) if origin == TESTGO else (PUBLIC_CANONICAL,)
    return (bool(title) and observed in (title, title + " | Web-R Notebook")
            and head.meta.get("og:title") == observed and head.meta.get("twitter:title") == observed
            and bool(description) and head.meta.get("og:description") == description
            and head.meta.get("twitter:description") == description
            and head.canonical in {base + path for base in canonical_origins}
            and head.meta.get("og:url") == head.canonical)


def public_list_contains(origin, row, path, *, page_size=None, language=None, search=False):
    title = row["title"]
    fields = {"tag": "notebook", "page": 1}
    if page_size is not None:
        fields["page_size"] = page_size
    if language is not None:
        title = json.loads(row["data_meta"])["editorial_locales"]["variants"][language]["title"]
        fields["lang"] = language
    if search:
        fields.update(txt_search=title, search_scope="title")
    result = json.loads(public_response(origin + "/blank/ajax_board/get_article_list/", fields))
    if (result.get("pending") or result.get("partial") or result.get("partial_sections")
            or result.get("ok") is False):
        return False
    entries = result["list"].values()
    matches = [entry for entry in entries if entry.get("url") == path]
    return len(matches) == 1 and matches[0].get("title") == title


def public_search_contains(origin, row, path, language=None):
    return public_list_contains(origin, row, path, language=language, search=True)


def public_sitemap_contains(origin, path, languages=()):
    index = ElementTree.fromstring(public_response(origin + "/sitemap_notebook_index.xml"))
    links = [loc.text for loc in index.iter(SITEMAP_NAMESPACE + "loc")]
    # Only the registered canonical Notebook shards may be followed.
    canonical = (PUBLIC_CANONICAL, TESTGO) if origin == TESTGO else (PUBLIC_CANONICAL,)
    origins = "(?:" + "|".join(map(re.escape, canonical)) + ")"
    suffix = r"(?:_[0-9]+|_editorial)?" if origin == TESTGO else r"(?:_[0-9]+)?"
    shard_pattern = origins + rf"(/sitemap_notebook{suffix}\.xml)"
    shards = [match[1] for link in links if link and (match := re.fullmatch(shard_pattern, link))]
    if index.tag != SITEMAP_NAMESPACE + "sitemapindex" or not shards or len(shards) != len(set(shards)):
        return False
    found = set()
    canonical_host = None
    variants = {code: path if code == "ko" else path + "?" + urlencode({"lang": code}) for code in languages}
    expected_paths = set(variants.values()) if variants else {path}
    for shard in shards:
        xml = ElementTree.iterparse(BytesIO(public_response(origin + shard, limit=MAX_SITEMAP_BYTES)), events=("end",))
        for _, entry in xml:
            if entry.tag != SITEMAP_NAMESPACE + "url":
                continue
            location = urlsplit(entry.findtext(SITEMAP_NAMESPACE + "loc", ""))
            if location.path == path:
                host = f"{location.scheme}://{location.netloc}"
                relative = location.path + ("?" + location.query if location.query else "")
                if (host not in canonical or location.fragment or relative not in expected_paths
                        or relative in found or canonical_host is not None and host != canonical_host):
                    return False
                if variants:
                    links = [link.attrib for link in entry.findall(XHTML_LINK)]
                    expected = {**{code: host + rel for code, rel in variants.items()}, "x-default": host + path}
                    if (len(links) != len(expected) or any(link.get("rel") != "alternate" for link in links)
                            or {link.get("hreflang"): link.get("href") for link in links} != expected):
                        return False
                found.add(relative)
                canonical_host = host
            entry.clear()
        if xml.root.tag != SITEMAP_NAMESPACE + "urlset":
            return False
    return found == expected_paths


def notebook_reader_matches(origin, row, language=None):
    fields = {"notebook_id": row["uuid_share"]}
    expected = {"title": row["title"], "description": row["description"],
                **{key: json.loads(row[key]) for key in FIELDS}}
    if language is None:
        fields["source_only"] = "true"
    else:
        fields["lang"] = language
        metadata = expected["data_meta"]
        variant = metadata.pop("editorial_locales")["variants"][language]
        expected.update(title=variant["title"], description=variant["description"], data_markdown=variant["markdown"])
        metadata.update(editorial_locale=language, editorial_chart_alt=variant["chart_alt"])
    response = json.loads(public_response(origin + "/webr/ajax_get_notebook_data/", fields))
    return (response.get("ok") is True and response.get("can_edit") is False
            and all(response["item"].get(key) == value for key, value in expected.items()))


def localized_notebook_reader_matches(origin, row):
    locales = json.loads(row["data_meta"]).get("editorial_locales")
    if locales is None:
        return True
    return (set(locales["variants"]) == set(SUPPORTED_LANGUAGES)
            and all(notebook_reader_matches(origin, row, code) for code in SUPPORTED_LANGUAGES))


def notebook_sitemap_languages(row):
    return SUPPORTED_LANGUAGES if "editorial_locales" in json.loads(row["data_meta"]) else ()


def notebook_title_search_matches(origin, row, path):
    languages = notebook_sitemap_languages(row)
    if not languages:
        return public_search_contains(origin, row, path)
    return all(public_search_contains(origin, row, path, code) for code in languages)


def require_testgo(row):
    path = f"/webr/notebook/view/{row['uuid_share']}/"
    checks = (
        ("detail_metadata", lambda: public_notebook_metadata(TESTGO, row, path)),
        ("reader_output", lambda: notebook_reader_matches(TESTGO, row)),
        ("title_search", lambda: notebook_title_search_matches(TESTGO, row, path)),
        ("sitemap", lambda: public_sitemap_contains(TESTGO, path, notebook_sitemap_languages(row))),
        ("localized_reader_output", lambda: localized_notebook_reader_matches(TESTGO, row)),
    )
    for name, verify in checks:
        try:
            passed = verify()
        except (OSError, ValueError, KeyError, TypeError, AttributeError, ElementTree.ParseError):
            passed = False
        if not passed:
            raise ValueError(f"testgo Notebook verification failed before registration: {name}")


def public_visibility(row):
    path = f"/webr/notebook/view/{row['uuid_share']}/"
    locale_revision = LOCALE_BASE in json.loads(row.get("updated_log", "{}"))
    languages = notebook_sitemap_languages(row)
    status = {}
    for origin in PUBLIC_ORIGINS:
        checks = {}
        for name, verify in (
            ("sitemap", lambda: public_sitemap_contains(origin, path, languages)),
            ("detail", lambda: (public_notebook_metadata(origin, row, path) and notebook_reader_matches(origin, row)
                                and localized_notebook_reader_matches(origin, row))),
            ("search", lambda: notebook_title_search_matches(origin, row, path)),
            ("list", lambda: checks["search"] if locale_revision
             else public_list_contains(origin, row, path, page_size=20)),
        ):
            try:
                checks[name] = verify()
            except (OSError, ValueError, KeyError, AttributeError, ElementTree.ParseError):
                checks[name] = False
            if name == "sitemap" and locale_revision and not checks[name]:
                break
        status[origin] = checks
    return status


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args], timeout=60)


def require_owned_source_refs(repo, request):
    pull_ref = f"refs/pull/{request['pr']}/head"
    expected = {pull_ref: request["commit"]}
    if request.get("operation") == LOCALE_OPERATION:
        expected = {pull_ref: request["original_head"], request["review_ref"]: request["commit"]}
    lines = git(repo, "ls-remote", "origin", *expected).decode().splitlines()
    actual = [tuple(line.split()) for line in lines]
    if len(actual) != len(expected) or set(actual) != {(sha, ref) for ref, sha in expected.items()}:
        raise ValueError("owned Notebook source identity changed")


def reconcile(repo, state, env, apply):
    if git(repo, "remote", "get-url", "origin").decode().strip() != f"git@github.com:{SOURCE}.git":
        raise ValueError("the queue reader requires the registered private editorial repository")
    # Intake updates the ordinary remote-tracking refs in this checkout.
    ref = f"refs/notebook-publisher/{BRANCH}"
    main = "refs/notebook-publisher/main"
    git(repo, "fetch", "-q", "--no-tags", "--atomic", "--refmap=", "origin",
        f"refs/heads/{BRANCH}:{ref}", f"refs/heads/main:{main}")
    feed = git(repo, "rev-parse", ref).decode().strip()
    head = git(repo, "rev-parse", main).decode().strip()
    entries = git(repo, "ls-tree", "-rz", feed, "--", READY).decode().split("\0")
    failed = []
    for entry in filter(None, entries):
        info, filename = entry.split("\t", 1)
        slug = filename.removeprefix(READY).removesuffix(".zip")
        mode, kind, blob = info.split()
        if mode != "100644" or kind != "blob" or filename != READY + slug + ".zip" or not ID.fullmatch(slug):
            raise ValueError("unexpected file in the verified Notebook queue")
        receipt = state / (slug + ".json")
        previous = json.loads(receipt.read_bytes()) if receipt.is_file() else {}
        if previous.get("blob") == blob and previous.get("status") == "published":
            continue
        try:
            if int(git(repo, "cat-file", "-s", blob)) > MAX_BYTES:
                raise ValueError("oversized Notebook queue item")
            request, document, published = load_bundle(git(repo, "cat-file", "blob", blob), slug)
            owned = request.get("schema") in OWNED_SCHEMAS
            request_path = owned_request_path(request) if owned else REQUESTS + slug + ".json"
            active = git(repo, "ls-tree", "--name-only", head, "--", request_path)
            if not active:
                continue
            if request != json.loads(git(repo, "show", f"{head}:{request_path}")):
                raise ValueError("verified input differs from the current publication request")
            row = native_row(request, document, published)
            registered = (previous.get("blob") == blob and previous.get("uuid") == row["uuid"]
                          and previous.get("native_status") in {"registered", "already_registered"})
            if owned:
                require_owned_source_refs(repo, request)
                if not registered:
                    path = f"/webr/notebook/view/{row['uuid']}/"
                    is_locale_revision = request.get("operation") == LOCALE_OPERATION
                    listed = (public_search_contains(TESTGO, row, path, language="ko") if is_locale_revision
                              else public_list_contains(TESTGO, row, path, page_size=20))
                    if (not public_response(TESTGO + "/community/notebook/") or not listed
                            or (is_locale_revision and not notebook_reader_matches(TESTGO, row))):
                        raise ValueError("testgo Notebook verification failed before registration")
            native_status = previous["native_status"] if registered else register(env, row, apply, test_verified=owned)
            result = {"status": native_status, "id": slug, "uuid": row["uuid"], "blob": blob}
            if native_status not in {"ready_to_register", "ready_to_localize"}:
                visibility = public_visibility(row)
                complete = all(all(checks.values()) for checks in visibility.values())
                result.update(status="published" if complete else "pending_public_visibility",
                              native_status=native_status, public_visibility=visibility)
            print(encode(result), flush=True)
            if apply:
                temp = receipt.with_suffix(".tmp")
                temp.write_text(encode(result) + "\n", encoding="utf-8")
                temp.replace(receipt)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, BadZipFile, SystemExit, subprocess.SubprocessError) as exc:
            print(encode({"status": "failed", "id": slug, "error": str(exc)}), flush=True)
            failed.append(slug)
    if failed:
        raise ValueError(f"{len(failed)} verified Notebook request(s) require retry")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--bundle", type=Path)
    source.add_argument("--source-repository", type=Path)
    parser.add_argument("--id")
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if bool(args.bundle) != bool(args.id):
        parser.error("--id is required with --bundle")
    if args.apply and args.bundle:
        parser.error("publication requires the verified Notebook queue")
    try:
        with args.lock.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            env = load_env(args.env_file)
            if args.source_repository:
                reconcile(args.source_repository, args.lock.parent, env, args.apply)
                return
            with args.bundle.open("rb") as bundle:
                row = native_row(*load_bundle(bundle.read(MAX_BYTES + 1), args.id))
            print(encode({"status": register(env, row, args.apply),
                          "id": args.id, "uuid": row["uuid"]}), flush=True)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
