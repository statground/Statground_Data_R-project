"""Prepare locale indexes and body shards for the existing Community CDN generation."""

import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory

from owned_publication import Blocked, HEX, canonical, digest, matches, private_path, strict_json
from owned_publication_workers import command, source_file
from qualify_webr_community_locales import LOCALES, MAX_CANDIDATE, qualify, receipt_artifact


INDEX_SCHEMA = "web-r.community.locale-index.v1"
BODIES_SCHEMA = "web-r.community.locale-bodies.v1"
UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
BUCKET = re.compile(r"[0-9a-f]{2}")
MAX_PLAINTEXT = 6 * 1024 * 1024
MAX_ASSET = 9 * 1024 * 1024


def index_path(language):
    return f"community/locales/{language}/index.json"


def bodies_path(language, bucket):
    return f"community/locales/{language}/bodies/{bucket}.json"


def context(manifest, language):
    return {"generation": manifest["generation"], "base_content_hash": manifest["content_hash"], "language": language}


def active_article(manifest, uid):
    item = manifest["items"].get(uid, {})
    return (item.get("uuid") == uid and item.get("source") == "rcommunity"
            and item.get("category_url") == "rcommunity")


def render_body_html(state, tools_revision, articles):
    inputs = {row["uuid"]: {lang: fields["body_markdown"] for lang, fields in row["locales"]["variants"].items()}
              for row in articles}
    with TemporaryDirectory() as temp:
        path = Path(temp)
        for name in ("prepare.py", "inventory.py"):
            (path / name).write_bytes(source_file(state / "git", tools_revision, f"r-community/tools/{name}"))
        (path / "source.json").write_bytes(canonical(inputs))
        program = (
            "import json; from pathlib import Path; from prepare import render_markdown; "
            "rows=json.loads(Path('source.json').read_bytes()); "
            "print(json.dumps({uid: {lang: render_markdown(body) for lang, body in fields.items()} "
            "for uid, fields in rows.items()}, ensure_ascii=False))"
        )
        return strict_json(command([sys.executable, "-EsB", "-c", program], cwd=path, timeout=90))


def encode_document(doc):
    # Match the exact plaintext hashed before the existing Community encryption.
    return json.dumps(doc, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def document_hash(doc):
    body = encode_document(doc)
    if len(body) > MAX_PLAINTEXT:
        raise Blocked("community_locale_document_size")
    return digest(body)


def build_documents(manifest, articles, html, variant_hashes):
    ids = {row["uuid"] for row in articles}
    if len(ids) != len(articles) or set(html) != ids or set(variant_hashes) != ids or not ids:
        raise Blocked("community_locale_export_identity")
    for row in articles:
        uid = row["uuid"]
        if (not matches(UUID, uid) or not active_article(manifest, uid)
                or manifest["items"][uid]["source_id"] != row["source_id"]
                or not matches(HEX, row["base_sha256"])
                or set(row["locales"]["variants"]) != LOCALES or set(html[uid]) != LOCALES
                or set(variant_hashes[uid]) != LOCALES):
            raise Blocked("community_locale_export_parent")

    documents, indexes = {}, {}
    for language in sorted(LOCALES):
        generation = context(manifest, language)
        bodies, items = {}, {}
        for row in sorted(articles, key=lambda item: item["uuid"]):
            uid = row["uuid"]
            fields = row["locales"]["variants"][language]
            body = html[uid][language]
            proof = variant_hashes[uid][language]
            if not body.strip() or proof != digest(canonical(fields)):
                raise Blocked("community_locale_export_variant")
            bodies.setdefault(uid[:2], {})[uid] = body
            items[uid] = {"base_sha256": row["base_sha256"], "title": fields["title"], "summary": fields["summary"],
                          "body_sha256": digest(body.encode()), "variant_sha256": proof}
        shards = {}
        for bucket, rows in sorted(bodies.items()):
            doc = {"schema": BODIES_SCHEMA, **generation, "bucket": bucket, "items": rows}
            documents[bodies_path(language, bucket)] = (language, doc)
            shards[bucket] = document_hash(doc)
        index = {"schema": INDEX_SCHEMA, **generation, "body_shards": shards, "items": items}
        documents[index_path(language)] = (language, index)
        indexes[language] = document_hash(index)
    return indexes, documents


def qualified_documents(settings, manifest):
    if set(settings) != {"state", "candidate", "archive_root", "selection", "test_job_id"}:
        raise Blocked("community_locale_export_config")
    state = private_path(Path(settings["state"]).absolute(), directory=True)
    with private_path(Path(settings["candidate"])).open("rb") as f:
        candidate_bytes = f.read(MAX_CANDIDATE + 1)
    if len(candidate_bytes) > MAX_CANDIDATE:
        raise Blocked("community_locale_candidate_size")
    test_job = settings["test_job_id"]
    proof = qualify(state, candidate_bytes, test_job, settings["selection"], Path(settings["archive_root"]))
    key = private_path(state / "receipt.key").read_bytes()
    _, artifact = receipt_artifact(state, key, test_job, {"test_verified"})
    articles = strict_json(candidate_bytes)["articles"]
    html = render_body_html(state, artifact.manifest["runtime"]["controller_commit"], articles)
    indexes, documents = build_documents(manifest, articles, html, proof["article_locale_sha256"])
    return indexes, documents, proof
