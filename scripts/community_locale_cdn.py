"""Prepare locale indexes and body shards for the existing Community CDN generation."""

import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory

from community_editorial_handoff import SignedEditorialInput
from owned_publication import Blocked, HEX, canonical, digest, matches, private_path, strict_json
from owned_publication_workers import command, exact_repo, source_file
from qualify_webr_community_locales import LOCALES, MAX_CANDIDATE, qualify, receipt_artifact, verify_public_parents


INDEX_SCHEMA = "web-r.community.locale-index.v1"
BODIES_SCHEMA = "web-r.community.locale-bodies.v1"
UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
BUCKET = re.compile(r"[0-9a-f]{2}")
MAX_PLAINTEXT = 6 * 1024 * 1024
MAX_ASSET = 9 * 1024 * 1024
PARENT_BASE = re.compile(r"https://cdn[.]jsdelivr[.]net/gh/statground/web-r_CDN2_community@([a-f0-9]{40})")
ARTICLE_REVISION_FIELDS = ("uuid", "source", "category_url", "source_id", "source_type", "published_at", "updated_at",
                           "title", "summary", "content", "source_items_json", "deduped_item_count")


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


def render_body_html(repo, tools_revision, articles):
    inputs = {row["uuid"]: {lang: fields["body_markdown"] for lang, fields in row["locales"]["variants"].items()}
              for row in articles}
    with TemporaryDirectory() as temp:
        path = Path(temp)
        for name in ("prepare.py", "inventory.py"):
            (path / name).write_bytes(source_file(repo, tools_revision, f"r-community/tools/{name}"))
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


def assemble_locale(manifest, language, items, bodies, documents):
    generation = context(manifest, language)
    shards = {}
    for bucket, rows in sorted(bodies.items()):
        doc = {"schema": BODIES_SCHEMA, **generation, "bucket": bucket, "items": dict(sorted(rows.items()))}
        documents[bodies_path(language, bucket)] = (language, doc)
        shards[bucket] = document_hash(doc)
    index = {"schema": INDEX_SCHEMA, **generation, "body_shards": shards, "items": dict(sorted(items.items()))}
    documents[index_path(language)] = (language, index)
    return document_hash(index)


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
        indexes[language] = assemble_locale(manifest, language, items, bodies, documents)
    return indexes, documents


def merge_retained_locales(previous, current, verified_assets, new_documents):
    fresh_ids = set(new_documents.get(index_path("ko"), (None, {"items": {}}))[1]["items"])
    retained_ids, changed_ids, removed_ids = set(), set(), set()
    titles = {language: {} for language in LOCALES}
    bodies = {language: {} for language in LOCALES}
    for _path, language, doc, _raw in verified_assets:
        if doc["schema"] == INDEX_SCHEMA:
            for uid, row in doc["items"].items():
                if uid in fresh_ids:
                    continue
                if not active_article(current, uid):
                    removed_ids.add(uid)
                    continue
                before, after = previous["items"][uid], current["items"][uid]
                if any(before.get(field) != after.get(field) for field in ARTICLE_REVISION_FIELDS):
                    changed_ids.add(uid)
                    continue
                retained_ids.add(uid)
                titles[language][uid] = row
        else:
            visible = {uid: body for uid, body in doc["items"].items() if uid in titles[language]}
            if visible:
                bodies[language][doc["bucket"]] = visible
    for language, doc in new_documents.values():
        if doc["schema"] == INDEX_SCHEMA:
            titles[language].update(doc["items"])
        else:
            bodies[language].setdefault(doc["bucket"], {}).update(doc["items"])

    indexes, documents = {}, {}
    if fresh_ids or retained_ids:
        for language in sorted(LOCALES):
            if set(titles[language]) != fresh_ids | retained_ids:
                raise Blocked("community_locale_republish_incomplete")
            indexes[language] = assemble_locale(current, language, titles[language], bodies[language], documents)
    return indexes, documents, {"locale_retained_article_count": len(retained_ids),
                                "locale_changed_article_count": len(changed_ids),
                                "locale_removed_article_count": len(removed_ids)}


def retained_locale_documents(root, key, parent, current, new_documents):
    from export_community_cdn import GENERATION_MANIFEST_SCHEMA, go_canonical_json_bytes
    from verify_community_generation_cdn import MAX_WORKSHOP_BYTES, VerificationBudget, decrypt_document, verified_locale_assets

    base = PARENT_BASE.fullmatch(parent.get("cdn_base_url", ""))
    if base is None or parent.get("complete") is not True:
        raise Blocked("community_locale_parent_authority")
    revision = base[1]
    exact_repo(root, "statground/web-r_CDN2_community", revision)
    budget = VerificationBudget(3, 0)

    def load(path, limit):
        budget.remaining()
        payload = source_file(root, revision, path)
        budget.remaining()
        if len(payload) > limit:
            raise Blocked("community_locale_parent_file_size")
        return payload

    path = "community/ko/index.json"
    previous = strict_json(decrypt_document(load(path, MAX_WORKSHOP_BYTES), key, path, "ko", MAX_WORKSHOP_BYTES))
    items = previous["items"]
    if (previous.get("schema") != GENERATION_MANIFEST_SCHEMA or previous.get("complete") is not True
            or previous.get("item_count") != len(items) or previous["item_count"] != parent["cdn_item_count"]
            or previous["identity_hash"] != parent["cdn_identity_hash"]
            or digest("\n".join(sorted(items)).encode()) != parent["cdn_identity_hash"]
            or digest(go_canonical_json_bytes(items)) != parent["cdn_content_hash"]
            or any(previous[field] != parent[field] for field in ("generation", "withdrawal_revision",
                                                                  "account_authority_revision", "category_authority_revision"))):
        raise Blocked("community_locale_parent_manifest")
    proof = {"generation": parent["generation"], "content_hash": parent["cdn_content_hash"]}
    return merge_retained_locales(previous, current, verified_locale_assets(previous, proof, key, load, budget), new_documents)


def qualified_documents(settings, manifest, *, expected_candidate_sha256=None):
    if isinstance(settings, SignedEditorialInput):
        if settings.entry["candidate_sha256"] != expected_candidate_sha256:
            raise Blocked("community_editorial_packet_candidate_digest")
        settings.verify_testgo()
        parent = settings.candidate["expected_community_authority"]
        articles = settings.candidate["articles"]
        tools_commit = settings.entry["tools_commit"]
        verify_public_parents(settings.repo, tools_commit, articles, parent)
        html = render_body_html(settings.repo, tools_commit, articles)
        indexes, documents = build_documents(manifest, articles, html, settings.candidate["test_article_locale_sha256"])
        return indexes, documents, {"candidate_sha256": expected_candidate_sha256, "test_job_id": settings.entry["test_job_id"],
                                    "public_parent": parent}
    if set(settings) != {"state", "candidate", "archive_root", "selection", "test_job_id"}:
        raise Blocked("community_locale_export_config")
    state = private_path(Path(settings["state"]).absolute(), directory=True)
    with private_path(Path(settings["candidate"])).open("rb") as f:
        candidate_bytes = f.read(MAX_CANDIDATE + 1)
    if len(candidate_bytes) > MAX_CANDIDATE:
        raise Blocked("community_locale_candidate_size")
    if expected_candidate_sha256 is not None and digest(candidate_bytes) != expected_candidate_sha256:
        raise Blocked("community_editorial_packet_candidate_digest")
    test_job = settings["test_job_id"]
    proof = qualify(state, candidate_bytes, test_job, settings["selection"], Path(settings["archive_root"]))
    key = private_path(state / "receipt.key").read_bytes()
    _, artifact = receipt_artifact(state, key, test_job, {"test_verified"})
    articles = strict_json(candidate_bytes)["articles"]
    html = render_body_html(state / "git", artifact.manifest["runtime"]["controller_commit"], articles)
    indexes, documents = build_documents(manifest, articles, html, proof["article_locale_sha256"])
    return indexes, documents, proof
