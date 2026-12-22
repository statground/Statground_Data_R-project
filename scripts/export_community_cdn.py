#!/usr/bin/env python3
"""Export selected community rows as encrypted web-R CDN payloads."""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import http.client
import json
import os
import re
import stat
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from clickhouse_http import build_clickhouse_url
from community_workshop_cover_assets import WORKSHOP_COVER_DIR
from workspace_paths import workspace_repo
from r_ecosystem_locales import SUPPORTED_LANGUAGES
from export_r_ecosystem_cdn import (
    ClickHouseExportError,
    clickhouse_error_category,
    env_bool,
    is_transient_clickhouse_export_failure,
)


ENCRYPTED_SCHEMA = "web-r.community.encrypted.v1"
MANIFEST_SCHEMA = "web-r.community.manifest.plain.v1"
GENERATION_MANIFEST_SCHEMA = "web-r.community.manifest.plain.v2"
GENERATION_PROOF_SCHEMA = "web-r.community.generation-proof.v2"
CANDIDATE_PROJECTION_SCHEMA = "web-r.community.candidate-cdn-projection.v1"
CANDIDATE_PREVIEW_SCHEMA = "web-r.community.candidate-preview.v1"
GENERATION_ROW_FIELDS = frozenset({
    "uuid", "source", "category", "category_url", "category_url_sub",
    "source_type", "source_id", "source_name", "platform", "title", "content",
    "user_uuid", "user_nickname", "user_role", "url", "deduped_item_count",
    "published_at", "updated_at", "withdrawal_revision",
    "account_authority_revision", "category_authority_revision",
})
CONTENT_SCHEMA = "web-r.community.content.plain.v1"
NOTEBOOK_LIST_LOCALE_SCHEMA = "webr.notebook.list-locale.v1"
WORKSHOP_MANIFEST_SCHEMA = "web-r.community.workshop.manifest.plain.v1"
WORKSHOP_CONTENT_SCHEMA = "web-r.community.workshop.content.plain.v1"
KEY_PURPOSE = "web-r:community-content:v1"
R_COMMUNITY_BOT_UUID = "019e1127-f5d7-7304-a916-31914e58e1e9"
R_COMMUNITY_BOT_NAME = "R Community"
R_COMMUNITY_BOT_ROLE = "Bot"
NOTEBOOK_BOT_UUID = "7b1c9fc4-7216-44cb-81b8-5fe17f2158bc"
NOTEBOOK_BOT_NAME = "Web-R Notebook"
NOTEBOOK_BOT_ROLE = "Bot"
R_PROJECT_BOT_UUID = "2aeeb31a-5cb1-47d8-bbb0-cb2d271c32ce"
R_PROJECT_BOT_NAME = "R Project"
R_PROJECT_BOT_ROLE = "Bot"
R_PROJECT_CONFERENCE_ID = "official:r:conferences"
POSIT_COMMUNITY_EVENTS_ID = "community:posit:events"
POSIT_COMMUNITY_EVENT_TAG = "Conferences & Events"
USE_R2026_WORKSHOP_KEY = "rconf-user-2026"
# These five identifiers are in Web-R's curated R Project conference catalog
# but are absent from the current collected conference rows. Keep them as
# source-attributed fallbacks only when the collected event did not provide the
# same identifier; never invent a date for the three undated DSC entries.
R_PROJECT_CONFERENCE_FALLBACKS = (
    ("rconf-dsc-2005", "DSC 2005", "Directions in Statistical Computing", "Seattle, WA, USA", "2005-08-13 00:00:00", "2005-08-14 23:59:59", "https://www.r-project.org/conferences/DSC-2005/", ""),
    ("rconf-dsc-2018", "DSC 2018", "Directions in Statistical Computing", "Stanford, CA, USA", "", "", "https://www.r-project.org/conferences/", "R Project conferences 페이지가 DSC 2018의 연도와 장소만 공개해 잘못된 1월 1일 날짜 대신 일정 미정으로 표시합니다."),
    ("rconf-dsc-2019", "DSC 2019", "Directions in Statistical Computing", "Stanford, CA, USA", "", "", "https://www.r-project.org/conferences/", "R Project conferences 페이지가 DSC 2019의 연도와 장소만 공개해 잘못된 1월 1일 날짜 대신 일정 미정으로 표시합니다."),
    ("rconf-dsc-2020", "DSC 2020", "Directions in Statistical Computing", "St Louis, MO, USA", "", "", "https://www.r-project.org/conferences/", "R Project conferences 페이지가 DSC 2020의 연도와 장소만 공개해 잘못된 1월 1일 날짜 대신 일정 미정으로 표시합니다."),
    ("rconf-r-summit-2015", "R Summit 2015", "R Foundation Summit", "Copenhagen, Denmark", "2015-06-27 00:00:00", "2015-06-28 23:59:59", "https://www.r-project.org/conferences/rsummit-2015/rsummit2015/", ""),
)
UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
GENERATION_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{6}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
DATE_RE = re.compile(r"(\d{4})-(\d{2})")
SAFE_ID_RE = re.compile(r"[^0-9A-Za-z._-]+")
MONTH_LOOKUP = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", default=".env", help="web_r_go .env path")
    parser.add_argument("--cdn-root", default=str(workspace_repo("web-r_CDN2_community")), help="web-r_CDN2_community checkout path")
    parser.add_argument("--language", default="ko", help="content language code")
    parser.add_argument("--limit", type=int, default=0, help="optional per-source row limit for smoke exports")
    parser.add_argument(
        "--generation",
        help="exact preloaded mart_webr.community_feed_snapshot_v1_local generation",
    )
    parser.add_argument("--candidate-receipt", type=Path, help="exact SQL loader receipt for --generation")
    parser.add_argument("--candidate-projection", type=Path, help="owner-only SQL candidate CDN projection for --generation")
    parser.add_argument("--candidate-preview", type=Path, help="owner-only candidate evidence for a dry-run export")
    parser.add_argument("--require-editorial-workshop", action="store_true")
    parser.add_argument(
        "--generation-rows-file", type=Path,
        help="owner-only exact public-serving JSONEachRow output from the SQL publisher principal",
    )
    parser.add_argument("--locale-input", type=Path, help="owner-only input for signed and verified Community translations")
    parser.add_argument("--locale-parent", type=Path, help="owner-only current native authority for retaining Community locales")
    parser.add_argument("--workshop-cover-input", type=Path, help="owner-only input for verified covers on existing Workshops")
    parser.add_argument("--editorial-handoff", type=Path, help="owner-only selection of verified editorial inputs")
    parser.add_argument("--workshop-editions-only", action="store_true", help="preserve all unrelated published items")
    parser.add_argument("--dry-run", action="store_true", help="query and encrypt without writing files")
    args = parser.parse_args()

    language = normalize_language(args.language)
    # Every selected community generation, digest, notebook, and workshop row
    # currently comes from a Korean-only serving contract. Do not stamp those
    # source bytes as a different language in a publishable CDN manifest.
    if language != "ko":
        raise SystemExit("community CDN export has only a Korean source contract")
    if args.candidate_preview and (
        not args.dry_run or not args.generation or not args.locale_parent or args.limit != 0
        or args.candidate_receipt or args.candidate_projection or args.generation_rows_file
        or args.require_editorial_workshop or args.locale_input or args.workshop_cover_input
        or args.editorial_handoff or args.workshop_editions_only
    ):
        raise SystemExit("candidate preview requires a dry run, exact generation and locale parent only")
    repo_root = Path.cwd()
    env = load_env(repo_root / args.env)
    key = derive_key(content_secret(env))
    cdn_root = (repo_root / args.cdn_root).resolve()
    generation = normalize_generation(args.generation) if args.generation else ""
    candidate_receipt, candidate_projection = None, None
    if generation and not args.candidate_preview:
        if language != "ko" or args.limit != 0 or not args.candidate_receipt or not args.candidate_projection:
            raise SystemExit("--generation requires ko, no --limit, and exact candidate receipt and projection")
        candidate_receipt = load_candidate_json(args.candidate_receipt, 64 * 1024)
        candidate_projection = load_candidate_json(args.candidate_projection, 16 * 1024 * 1024, owner_only=True)
    elif not generation:
        if (args.candidate_receipt or args.candidate_projection or args.generation_rows_file
                or args.require_editorial_workshop or args.locale_input or args.locale_parent or args.workshop_cover_input
                or args.editorial_handoff):
            raise SystemExit("candidate evidence requires --generation")

    authority = load_candidate_json(args.locale_parent, 64 * 1024, owner_only=True) if args.locale_parent else None
    authority_hash = hashlib.sha256(go_canonical_json_bytes(authority)).hexdigest() if authority is not None else ""
    preview_rows = None
    if args.candidate_preview:
        preview = load_candidate_json(args.candidate_preview, 64 * 1024, owner_only=True)
        preview_rows = load_generation_rows_file(args.candidate_preview.with_name("public-rows.jsonl"))
        verify_candidate_preview(generation, authority, authority_hash, preview, preview_rows)
    editorial, editorial_result = {}, {}
    if args.editorial_handoff:
        if authority is None or args.locale_input or args.workshop_cover_input:
            raise SystemExit("--editorial-handoff requires --locale-parent and a single input path")
        from community_editorial_handoff import read_handoff
        from owned_publication import Blocked

        try:
            editorial, editorial_result = read_handoff(args.editorial_handoff, authority_hash)
        except Blocked as exc:
            raise SystemExit(f"Community editorial handoff blocked: {exc}") from None
        except (OSError, ValueError, TypeError, KeyError):
            raise SystemExit("Community editorial handoff is unavailable or invalid") from None
    expected_candidates = editorial_result.get("editorial_packet_candidate_sha256", {})
    if args.workshop_editions_only:
        if set(expected_candidates) != {"workshop-editions"}:
            raise SystemExit("Workshop-only export requires the signed Workshop edition selection")
        if candidate_receipt.get("preserved_parent_authority") != authority_hash:
            raise SystemExit("Workshop-only export requires a certified copy of the current Community parent")

    try:
        if generation:
            if preview_rows is not None:
                generation_rows = preview_rows
            elif args.generation_rows_file:
                generation_rows = load_generation_rows_file(args.generation_rows_file)
            else:
                generation_rows = fetch_json_rows(
                    env,
                    generation_community_sql(generation, args.limit),
                    query_name="community_generation",
                )
            digest_rows: list[dict[str, Any]] = []
            notebook_rows: list[dict[str, Any]] = []
        else:
            generation_rows = []
            digest_rows = fetch_json_rows(env, digest_sql(args.limit), query_name="community_digest")
            notebook_rows = fetch_json_rows(env, notebook_sql(args.limit), query_name="community_notebook")
        workshop_rows, workshop_event_rows, workshop_post_rows = [], [], []
        if not args.workshop_editions_only:
            workshop_rows = fetch_json_rows(env, workshop_sql(args.limit), query_name="community_workshop")
            workshop_event_rows = fetch_json_rows(env, workshop_event_sql(args.limit), query_name="community_workshop_event")
            workshop_post_rows = fetch_json_rows(env, workshop_post_sql(args.limit), query_name="community_workshop_post")
    except ClickHouseExportError as exc:
        if not args.candidate_preview and env_bool(env, "WEBR_COMMUNITY_CDN_EXPORT_TRANSIENT_FAIL_OPEN", False) and is_transient_clickhouse_export_failure(exc.status_code, exc.category, exc.detail):
            print(
                f"[warn] Web-R community CDN export deferred query={exc.query_name} reason={exc.category}",
                file=sys.stderr,
            )
            print(json.dumps(deferred_community_export_result(exc), ensure_ascii=False))
            return 0
        raise SystemExit(str(exc)) from exc

    payloads: dict[str, tuple[str, dict[str, Any]]] = {}
    manifest_items: dict[str, dict[str, Any]] = {}
    workshop_manifest_items: dict[str, dict[str, Any]] = {}
    workshop_posts: dict[str, list[dict[str, Any]]] = {}
    duplicate_count = 0

    for row in generation_rows:
        item = generation_community_item(row, language)
        uuid = text(item.get("uuid"))
        if not uuid:
            continue
        if uuid in payloads:
            duplicate_count += 1
            continue
        rel_path = community_payload_path(
            language,
            text(item.get("kind")),
            uuid,
            first_text(item.get("published_at"), item.get("updated_at")),
        )
        item["path"] = rel_path
        payloads[uuid] = (rel_path, {"schema": CONTENT_SCHEMA, "item": item})
        manifest_items[uuid] = item

    for row in digest_rows:
        uuid = normalize_uuid(row.get("uuid"))
        if not uuid:
            continue
        if uuid in payloads:
            duplicate_count += 1
            continue
        published_at = first_text(row.get("published_at"), row.get("updated_at"))
        rel_path = community_payload_path(language, "rcommunity", uuid, published_at)
        item = {
            "uuid": uuid,
            "kind": "rcommunity",
            "source": "rcommunity",
            "language": language,
            "published_at": text(published_at),
            "updated_at": text(row.get("updated_at")),
            "path": rel_path,
            "base_url": "",
            "user_uuid": R_COMMUNITY_BOT_UUID,
            "user_nickname": R_COMMUNITY_BOT_NAME,
            "user_role": R_COMMUNITY_BOT_ROLE,
            "category": "R Community",
            "category_url": "rcommunity",
            "category_url_sub": "",
            "source_type": text(row.get("source_type")),
            "source_id": text(row.get("source_id")),
            "source_name": text(row.get("source_name")),
            "platform": text(row.get("platform")),
            "title": text(row.get("title")) or "R Community 일일 요약",
            "summary": text(row.get("summary")),
            "content": text(row.get("summary")),
            "source_items_json": text(row.get("source_items_json")),
            "url": f"/community/read/{uuid}/",
            "deduped_item_count": int_value(row.get("deduped_item_count")),
        }
        payloads[uuid] = (rel_path, {"schema": CONTENT_SCHEMA, "item": item})
        manifest_items[uuid] = item

    for row in notebook_rows:
        uuid = normalize_uuid(row.get("uuid"))
        if not uuid:
            continue
        if uuid in payloads:
            duplicate_count += 1
            continue
        published_at = first_text(row.get("published_at"), row.get("updated_at"))
        rel_path = community_payload_path(language, "notebook", uuid, published_at)
        title = text(row.get("title")) or "제목 없음"
        description = text(row.get("description"))
        item = {
            "uuid": uuid,
            "kind": "notebook",
            "source": "notebook",
            "language": language,
            "published_at": text(published_at),
            "updated_at": text(row.get("updated_at")),
            "path": rel_path,
            "base_url": "",
            "user_uuid": NOTEBOOK_BOT_UUID,
            "user_nickname": NOTEBOOK_BOT_NAME,
            "user_role": NOTEBOOK_BOT_ROLE,
            "category": "Web-R Notebook",
            "category_url": "notebook",
            "category_url_sub": "",
            "source_type": "notebook",
            "source_id": "web-r-notebook",
            "source_name": NOTEBOOK_BOT_NAME,
            "platform": "Web-R",
            "title": title,
            "summary": description,
            "content": description,
            "source_items_json": "",
            "url": text(row.get("url")),
            "deduped_item_count": 0,
        }
        payloads[uuid] = (rel_path, {"schema": CONTENT_SCHEMA, "item": item})
        manifest_items[uuid] = item

    for row in workshop_post_rows:
        post = workshop_post_item(row)
        workshop_key = text(post.get("workshop_key"))
        if not workshop_key:
            continue
        workshop_posts.setdefault(workshop_key, []).append(post)

    for row in workshop_rows:
        item = workshop_catalog_item(row, language)
        uuid = text(item.get("uuid"))
        if not uuid:
            continue
        if uuid in workshop_manifest_items:
            duplicate_count += 1
            continue
        rel_path = workshop_payload_path(language, uuid, first_text(item.get("starts_at"), item.get("updated_at"), item.get("published_at")))
        item["path"] = rel_path
        item["url"] = f"/workshop/read/{urllib.parse.quote(uuid)}/"
        posts = workshop_posts.get(text(item.get("board_key")), [])
        payloads["workshop:" + uuid] = (rel_path, {"schema": WORKSHOP_CONTENT_SCHEMA, "workshop": item, "posts": posts})
        workshop_manifest_items[uuid] = item

    for row in workshop_event_rows:
        item = workshop_event_item(row, language)
        uuid = text(item.get("uuid"))
        if not uuid:
            continue
        if uuid in workshop_manifest_items:
            continue
        rel_path = workshop_payload_path(language, uuid, first_text(item.get("starts_at"), item.get("updated_at"), item.get("published_at")))
        item["path"] = rel_path
        item["url"] = f"/workshop/read/{urllib.parse.quote(uuid)}/"
        posts = workshop_posts.get(text(item.get("board_key")), [])
        payloads["workshop:" + uuid] = (rel_path, {"schema": WORKSHOP_CONTENT_SCHEMA, "workshop": item, "posts": posts})
        workshop_manifest_items[uuid] = item

    if args.workshop_editions_only:
        workshop_manifest_items, workshop_posts = preserve_workshop_catalog(cdn_root, key, authority, payloads)
    else:
        add_r_project_conference_fallbacks(workshop_manifest_items, payloads, workshop_posts, language)
        apply_reviewed_workshop_covers(workshop_manifest_items)

    cover_documents, cover_result = {}, {}
    cover_settings = editorial.get("covers")
    if authority is not None or args.workshop_cover_input or cover_settings is not None or (cdn_root / WORKSHOP_COVER_DIR).is_dir():
        from community_locale_cdn import PARENT_BASE
        from community_workshop_cdn import workshop_cover_documents
        from owned_publication import Blocked
        from qualify_webr_workshop_covers import qualify as qualify_workshop_covers

        try:
            approved_covers = {}
            if args.workshop_cover_input:
                cover_settings = load_candidate_json(args.workshop_cover_input, 64 * 1024, owner_only=True)
            if cover_settings is not None:
                approved_covers, cover_result = qualify_workshop_covers(
                    cover_settings, expected_candidate_sha256=expected_candidates.get("covers"),
                )
            parent_revision = None
            expected_parent = cover_result.get("workshop_cover_public_parent")
            if authority is not None:
                base = PARENT_BASE.fullmatch(authority.get("cdn_base_url", ""))
                if base is None or expected_parent not in (None, authority_hash):
                    raise Blocked("workshop_cover_inheritance_parent_changed")
                parent_revision = base[1]
                expected_parent = authority_hash
            cover_documents = workshop_cover_documents(
                cdn_root, workshop_manifest_items, approved_covers, expected_parent,
                parent_revision=parent_revision,
            )
            if any((cdn_root / path).resolve() != cdn_root / path for path in cover_documents):
                raise Blocked("workshop_cover_output_path")
        except Blocked as exc:
            raise SystemExit(f"Workshop cover export blocked: {exc}") from None
        except (OSError, ValueError, TypeError, KeyError):
            raise SystemExit("Workshop cover source, parent or publication evidence is invalid") from None
    if cover_documents:
        cover_result["workshop_cover_asset_count"] = len(cover_documents)

    workshop_edition_result = {}
    if authority is not None:
        from community_editorial_handoff import SignedEditorialInput
        from community_workshop_editions import retain_workshop_editions
        from owned_publication import Blocked
        from qualify_webr_workshop_editions import KIND as WORKSHOP_EDITIONS

        try:
            settings = editorial.get(WORKSHOP_EDITIONS)
            selected = None
            if settings is not None:
                if (not isinstance(settings, SignedEditorialInput)
                        or settings.entry["candidate_sha256"] != expected_candidates.get(WORKSHOP_EDITIONS)):
                    raise Blocked("workshop_edition_export_signed_transfer")
                settings.verify_testgo()
                selected = settings.candidate["workshop_editions"]
            workshop_edition_result = retain_workshop_editions(cdn_root, key, authority, workshop_manifest_items,
                                                               selected=selected)
            if settings is not None:
                workshop_edition_result.update(workshop_edition_test_job_id=settings.entry["test_job_id"],
                                               workshop_edition_candidate_sha256=settings.entry["candidate_sha256"])
        except Blocked as exc:
            raise SystemExit(f"Workshop edition export blocked: {exc}") from None
        except (OSError, ValueError, TypeError, KeyError):
            raise SystemExit("Workshop parent language editions are invalid") from None

    generation_proof: dict[str, Any] | None = None
    if generation:
        if args.require_editorial_workshop:
            from publish_webr_community_editorial import WORKSHOP_SOURCE, approved_selection

            expected = approved_selection()["workshop"]
            registered = workshop_manifest_items.get(expected["slug"], {})
            if (registered.get("source_id") != WORKSHOP_SOURCE
                    or registered.get("canonical_url") != expected["canonical_url"]):
                raise SystemExit("the exact approved Workshop is missing from the publication export")
        generation_proof = community_generation_proof(generation, manifest_items, generation_rows)
        if preview_rows is None:
            verify_candidate_evidence(generation_proof, generation_rows, candidate_receipt, candidate_projection)
        manifest = {
            "schema": GENERATION_MANIFEST_SCHEMA,
            "language": language,
            "generation": generation,
            "complete": True,
            "item_count": generation_proof["item_count"],
            "identity_hash": generation_proof["identity_hash"],
            "content_hash": generation_proof["content_hash"],
            "withdrawal_revision": generation_proof["withdrawal_revision"],
            "account_authority_revision": generation_proof["account_authority_revision"],
            "category_authority_revision": generation_proof["category_authority_revision"],
            "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "items": manifest_items,
        }
    else:
        manifest = {
            "schema": MANIFEST_SCHEMA,
            "language": language,
            "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "items": manifest_items,
        }
    notebook_locale_documents = {}
    if args.workshop_editions_only:
        notebook_locale_documents = preserve_workshop_release_notebooks(cdn_root, key, authority, manifest)
    elif generation:
        notebook_ids = sorted(
            uuid for uuid, item in manifest_items.items()
            if item["source"] == "notebook" and item["user_uuid"] == NOTEBOOK_BOT_UUID
        )
        notebook_display_rows = []
        try:
            for offset in range(0, len(notebook_ids), 256):
                notebook_display_rows.extend(fetch_json_rows(
                    env, notebook_sql(0, display_ids=notebook_ids[offset:offset + 256]),
                    query_name="community_notebook_display",
                ))
        except ClickHouseExportError as exc:
            if not args.candidate_preview and env_bool(env, "WEBR_COMMUNITY_CDN_EXPORT_TRANSIENT_FAIL_OPEN", False) and is_transient_clickhouse_export_failure(exc.status_code, exc.category, exc.detail):
                print(json.dumps(deferred_community_export_result(exc), ensure_ascii=False))
                return 0
            raise SystemExit(str(exc)) from exc
        notebook_locale_documents = notebook_display_documents(manifest, notebook_display_rows)
    if notebook_locale_documents:
        manifest["notebook_display"] = {
            locale: hashlib.sha256(community_document_bytes(document)).hexdigest()
            for locale, document in notebook_locale_documents.items()
        }
    locale_documents, locale_result = {}, dict(editorial_result)
    if generation:
        locale_result["notebook_display_locales"] = len(notebook_locale_documents)
        locale_result["notebook_display_items"] = len(notebook_locale_documents.get("ko", {}).get("items", {}))
    locale_settings = editorial.get("locales")
    if args.locale_input or locale_settings is not None or authority is not None or generation and (cdn_root / "community/locales").is_dir():
        from community_locale_cdn import index_path, qualified_documents, retained_locale_documents
        from owned_publication import Blocked

        try:
            indexes, proof = {}, {}
            if args.locale_input:
                locale_settings = load_candidate_json(args.locale_input, 64 * 1024, owner_only=True)
            if locale_settings is not None:
                indexes, locale_documents, proof = qualified_documents(
                    locale_settings, manifest, expected_candidate_sha256=expected_candidates.get("locales"),
                )
                locale_result.update(locale_test_job_id=proof["test_job_id"],
                                     locale_candidate_sha256=proof["candidate_sha256"])
            if authority is not None:
                parent_matches = not proof or proof["public_parent"] == authority_hash
                cover_matches = cover_result.get("workshop_cover_public_parent", authority_hash) == authority_hash
                if not parent_matches or not cover_matches:
                    raise Blocked("community_locale_export_parent_changed")
                indexes, locale_documents, retained = retained_locale_documents(cdn_root, key, authority, manifest, locale_documents)
                if args.workshop_editions_only and (retained["locale_changed_article_count"] or retained["locale_removed_article_count"]):
                    raise Blocked("workshop_edition_export_article_changed")
                locale_result.update(retained, locale_parent_generation=authority["generation"],
                                     locale_parent_authority=authority_hash)
            elif (cdn_root / "community/locales").is_dir():
                raise Blocked("community_locale_parent_required")
        except Blocked as exc:
            raise SystemExit(f"Community locale export blocked: {exc}") from None
        except (OSError, ValueError, TypeError, KeyError):
            raise SystemExit("Community locale export input or evidence is invalid") from None
        if indexes:
            manifest["locale_indexes"] = indexes
        localized = locale_documents.get(index_path("ko"), (None, {"items": {}}))[1]["items"]
        locale_result.update(locale_artifact_count=len(locale_documents), locale_count=len(indexes),
                             locale_article_count=len(localized))
    workshop_proof = workshop_export_proof(workshop_manifest_items, workshop_posts)
    workshop_manifest = {
        "schema": WORKSHOP_MANIFEST_SCHEMA,
        "language": language,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "catalog_token": workshop_proof["catalog_token"],
        "items": workshop_manifest_items,
    }
    current_payload_paths = {rel_path for rel_path, _payload in payloads.values()}

    if args.dry_run:
        dry_result = community_export_result(
            len(digest_rows),
            len(notebook_rows),
            len(manifest_items),
            len(workshop_manifest_items),
            sum(len(posts) for posts in workshop_posts.values()),
            len(workshop_manifest_items),
            len(payloads),
            duplicate_count,
        )
        if generation_proof is not None:
            dry_result.update(generation_export_result(generation_proof))
        dry_result.update(workshop_export_result(workshop_proof))
        dry_result.update(workshop_edition_result)
        dry_result.update(locale_result)
        dry_result.update(cover_result)
        if preview_rows is not None:
            dry_result.update(candidate_loaded=False, preview_source_sha256=preview["source_sha256"],
                              preview_rows_sha256=preview["public_rows_sha256"])
        print(json.dumps(dry_result, ensure_ascii=False))
        return 0

    for uuid, (rel_path, payload) in payloads.items():
        encrypted = encrypt_document(payload, key, rel_path, language, encrypted_doc_uuid(payload, uuid))
        write_json_atomic(cdn_root / rel_path, encrypted)

    for path, (locale, document) in locale_documents.items():
        write_json_atomic(cdn_root / path, encrypt_document(document, key, path, locale, ""))

    for locale, document in notebook_locale_documents.items():
        path = f"community/notebook-display/{locale}.json"
        write_json_atomic(cdn_root / path, encrypt_document(document, key, path, locale, ""))

    for path, body in cover_documents.items():
        target = cdn_root / path
        if not target.is_file() or target.stat().st_size != len(body) or target.read_bytes() != body:
            write_bytes_atomic(target, body)

    manifest_path = f"community/{language}/index.json"
    encrypted_manifest = encrypt_document(manifest, key, manifest_path, language, "")
    write_json_atomic(cdn_root / manifest_path, encrypted_manifest)
    if generation_proof is not None:
        write_json_atomic(cdn_root / f"community/{language}/generation-proof.json", generation_proof)
    workshop_manifest_path = f"community/{language}/workshop/index.json"
    encrypted_workshop_manifest = encrypt_document(workshop_manifest, key, workshop_manifest_path, language, "")
    write_json_atomic(cdn_root / workshop_manifest_path, encrypted_workshop_manifest)
    pruned_payloads = 0
    if args.limit <= 0:
        pruned_payloads = prune_stale_notebook_payloads(cdn_root, language, current_payload_paths)

    result = community_export_result(
        len(digest_rows),
        len(notebook_rows),
        len(manifest_items),
        len(workshop_manifest_items),
        sum(len(posts) for posts in workshop_posts.values()),
        len(workshop_manifest_items),
        len(payloads),
        duplicate_count,
    )
    result["pruned_payloads"] = pruned_payloads
    result.update(locale_result)
    result.update(cover_result)
    if generation_proof is not None:
        result.update(generation_export_result(generation_proof))
    result.update(workshop_export_result(workshop_proof))
    result.update(workshop_edition_result)
    print(json.dumps(result, ensure_ascii=False))
    return 0


def community_export_result(
    digest_count: int,
    notebook_count: int,
    community_export_count: int,
    workshop_count: int,
    workshop_post_count: int,
    workshop_export_count: int,
    export_count: int,
    duplicate_count: int,
) -> dict[str, Any]:
    return {
        "digest": digest_count,
        "notebook": notebook_count,
        "community_export": community_export_count,
        "workshop": workshop_count,
        "workshop_posts": workshop_post_count,
        "workshop_export": workshop_export_count,
        "export": export_count,
        "duplicates": duplicate_count,
        "export_deferred": False,
    }


def deferred_community_export_result(exc: ClickHouseExportError) -> dict[str, Any]:
    result = community_export_result(0, 0, 0, 0, 0, 0, 0, 0)
    result.update(
        {
            "export_deferred": True,
            "deferred_query": exc.query_name,
            "deferred_reason": exc.category,
            "deferred_http_status": exc.status_code,
        }
    )
    return result


def generation_export_result(proof: dict[str, Any]) -> dict[str, Any]:
    return {
        "generation": proof["generation"],
        "generation_complete": proof["complete"],
        "generation_item_count": proof["item_count"],
        "generation_identity_hash": proof["identity_hash"],
        "generation_content_hash": proof["content_hash"],
    }


def workshop_export_result(proof: dict[str, Any]) -> dict[str, Any]:
    return {
        "workshop_complete": proof["complete"],
        "workshop_item_count": proof["item_count"],
        "workshop_post_count": proof["post_count"],
        "workshop_identity_hash": proof["identity_hash"],
        "workshop_content_hash": proof["content_hash"],
        "workshop_catalog_token": proof["catalog_token"],
    }


def normalize_generation(value: Any) -> str:
    normalized = text(value)
    if not GENERATION_RE.fullmatch(normalized):
        raise SystemExit("--generation must be an exact UTC DateTime64(6) value")
    try:
        parsed = datetime.strptime(normalized, "%Y-%m-%d %H:%M:%S.%f")
    except ValueError as exc:
        raise SystemExit("--generation must be an exact UTC DateTime64(6) value") from exc
    if parsed.strftime("%Y-%m-%d %H:%M:%S.%f") != normalized:
        raise SystemExit("--generation must be an exact UTC DateTime64(6) value")
    return normalized


def generation_community_sql(generation: str, limit: int) -> str:
    generation = normalize_generation(generation)
    suffix = f"\nLIMIT {int(limit)}" if limit and limit > 0 else ""
    return f"""
SELECT uuid,
       source,
       category,
       category_url,
       category_url_sub,
       source_type,
       source_id,
       source_name,
       platform,
       title,
       content,
       user_uuid,
       user_nickname,
       user_role,
       url,
       toUInt64(cnt_read) AS deduped_item_count,
       formatDateTime(created_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul') AS published_at,
       if(isNull(updated_at), '', formatDateTime(updated_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul')) AS updated_at,
       toUInt64(withdrawal_revision) AS withdrawal_revision,
       toUInt64(account_authority_revision) AS account_authority_revision,
       toUInt64(category_authority_revision) AS category_authority_revision
  FROM mart_webr.community_feed_snapshot_v1_local
 WHERE generation_id = toDateTime64('{generation}', 6, 'UTC')
   AND tombstone = 0
   AND article_active = 1
   AND user_blocked = 0
   AND user_active = 1
   AND is_secret = 0
   AND language_code = 'ko'
   AND category_url IN ('rcommunity', 'notebook')
 ORDER BY uuid{suffix}
FORMAT JSONEachRow
"""


def generation_community_item(row: dict[str, Any], language: str) -> dict[str, Any]:
    uuid = normalize_uuid(row.get("uuid"))
    source = text(row.get("source"))
    if not uuid or source not in {"rcommunity", "notebook"}:
        return {}
    title = text(row.get("title")) or "제목 없음"
    content = text(row.get("content"))
    return {
        "uuid": uuid,
        "kind": source,
        "language": language,
        "published_at": text(row.get("published_at")),
        "updated_at": text(row.get("updated_at")),
        "path": "",
        "base_url": "",
        "source": source,
        "user_uuid": text(row.get("user_uuid")),
        "user_nickname": text(row.get("user_nickname")),
        "user_role": text(row.get("user_role")),
        "category": text(row.get("category")),
        "category_url": text(row.get("category_url")),
        "category_url_sub": text(row.get("category_url_sub")),
        "source_type": text(row.get("source_type")),
        "source_id": text(row.get("source_id")),
        "source_name": text(row.get("source_name")),
        "platform": text(row.get("platform")),
        "title": title,
        "summary": content,
        "content": content,
        "source_items_json": "",
        "url": text(row.get("url")),
        "deduped_item_count": int_value(row.get("deduped_item_count")),
    }


def preserve_workshop_catalog(root, key, parent, payloads):
    """Keep existing events, timestamps and posts for a Workshop-only release."""
    from verify_community_generation_cdn import decrypt_workshop, workshop_inventory

    index = "community/ko/workshop/index.json"
    artifacts, count = workshop_inventory(root, key, parent["cdn_base_url"])
    items = decrypt_workshop(artifacts[0][1], key, index)["items"]
    assert artifacts[0][0] == index and len(items) == count
    encrypted = dict(artifacts)
    posts = {}
    for uid, item in items.items():
        path = item["path"]
        detail = decrypt_workshop(encrypted[path], key, path)
        board = item.get("board_key") or uid
        posts[board] = detail["posts"]
        detail["workshop"] = item
        payloads["workshop:" + uid] = (path, detail)
    return items, posts


def preserve_workshop_release_notebooks(root, key, parent, current):
    """Rebind the existing display editions after proving the Community items match."""
    from community_locale_cdn import PARENT_BASE
    from owned_publication_workers import source_file
    from verify_community_generation_cdn import (
        MAX_WORKSHOP_BYTES, VerificationBudget, decrypt_document, verified_notebook_display_assets,
    )

    fields = {"item_count": "cdn_item_count", "identity_hash": "cdn_identity_hash", "content_hash": "cdn_content_hash"}
    if any(current[key] != parent[parent_key] for key, parent_key in fields.items()):
        raise SystemExit("Workshop-only candidate would change published Community content")
    revision = PARENT_BASE.fullmatch(parent["cdn_base_url"])[1]
    def load(path, limit):
        raw = source_file(root, revision, path)
        if len(raw) > limit:
            raise ValueError("published Notebook display exceeds its size limit")
        return raw

    index = "community/ko/index.json"
    previous = json.loads(decrypt_document(load(index, MAX_WORKSHOP_BYTES), key, index, "ko", MAX_WORKSHOP_BYTES))
    proof = {"generation": parent["generation"], "content_hash": parent["cdn_content_hash"]}
    documents = {}
    for path, encrypted in verified_notebook_display_assets(previous, proof, key, load, VerificationBudget(3, 0)):
        locale = Path(path).stem
        document = json.loads(decrypt_document(encrypted, key, path, locale, MAX_WORKSHOP_BYTES))
        document["generation"] = current["generation"]
        documents[locale] = document
    return documents


def notebook_display_documents(manifest: dict[str, Any], rows: list[dict[str, Any]]) -> dict[str, Any]:
    indexes: dict[str, dict[str, Any]] = {locale: {} for locale in SUPPORTED_LANGUAGES}
    seen = set()
    for row in sorted(rows, key=lambda row: text(row.get("uuid"))):
        uid = normalize_uuid(row.get("uuid"))
        item = manifest["items"].get(uid, {})
        if (item.get("source") != "notebook" or item.get("user_uuid") != NOTEBOOK_BOT_UUID
                or any(item.get(field) != text(row.get(field)) for field in ("title", "published_at", "updated_at", "url"))
                or item.get("content") != text(row.get("description"))):
            continue
        source_sha = text(row.get("editorial_source_sha256"))
        if not source_sha and not row.get("editorial_schema"):
            continue
        editions = row.get("editorial_display")
        if (uid in seen or not re.fullmatch(r"[0-9a-f]{64}", source_sha)
                or row.get("editorial_schema") != "webr.editorial-notebook-locales.v1"
                or not isinstance(editions, list)
                or any(not isinstance(edition, list) or len(edition) != 3 for edition in editions)
                or len(editions) != len(SUPPORTED_LANGUAGES)
                or {text(edition[0]) for edition in editions} != set(SUPPORTED_LANGUAGES)
                or any(not isinstance(value, str) or not value.strip()
                       for edition in editions for value in edition)):
            raise SystemExit("Notebook display editions do not match the complete locale contract")
        seen.add(uid)
        for locale, title, summary in editions:
            indexes[locale][uid] = {"title": title, "summary": summary, "source_sha256": source_sha}
    return {
        locale: {"schema": NOTEBOOK_LIST_LOCALE_SCHEMA, "language": locale,
                 "generation": manifest["generation"], "content_hash": manifest["content_hash"],
                 "items": items}
        for locale, items in indexes.items() if items
    }


def go_canonical_json_bytes(value: Any) -> bytes:
    body = json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    # encoding/json always escapes these two runes even with SetEscapeHTML(false).
    body = body.replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")
    return body.encode("utf-8")


def community_generation_proof(
    generation: str,
    items: dict[str, dict[str, Any]],
    rows: list[dict[str, Any]],
) -> dict[str, Any]:
    generation = normalize_generation(generation)
    if not items or len(items) != len(rows):
        raise SystemExit("generation community export is empty or contains invalid/duplicate identities")
    identities = sorted(items)
    withdrawal_revisions = [int_value(row.get("withdrawal_revision")) for row in rows]
    account_revisions = {int_value(row.get("account_authority_revision")) for row in rows}
    category_revisions = {int_value(row.get("category_authority_revision")) for row in rows}
    if any(revision < 0 for revision in withdrawal_revisions) or len(account_revisions) != 1 or len(category_revisions) != 1:
        raise SystemExit("generation community export mixes authority revisions")
    account_revision = next(iter(account_revisions))
    category_revision = next(iter(category_revisions))
    if account_revision <= 0 or category_revision <= 0:
        raise SystemExit("generation community export has incomplete authority revisions")
    return {
        "schema": GENERATION_PROOF_SCHEMA,
        "generation": generation,
        "complete": True,
        "item_count": len(items),
        "identity_hash": hashlib.sha256("\n".join(identities).encode("utf-8")).hexdigest(),
        "content_hash": hashlib.sha256(go_canonical_json_bytes(items)).hexdigest(),
        "withdrawal_revision": max(withdrawal_revisions, default=0),
        "account_authority_revision": account_revision,
        "category_authority_revision": category_revision,
    }


def strict_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("candidate evidence contains a duplicate JSON key")
        result[key] = value
    return result


def load_candidate_json(path: Path, max_bytes: int, *, owner_only: bool = False) -> dict[str, Any]:
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC
    try:
        descriptor = os.open(path, flags)
        with os.fdopen(descriptor, "rb") as source:
            metadata = os.fstat(source.fileno())
            if (
                not stat.S_ISREG(metadata.st_mode)
                or metadata.st_size <= 0
                or metadata.st_size > max_bytes
                or (owner_only and (metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077))
            ):
                raise ValueError("candidate evidence file has an invalid owner, mode, or size")
            body = source.read(max_bytes + 1)
        if len(body) > max_bytes:
            raise ValueError("candidate evidence file is too large")
        value = json.loads(body.decode("utf-8"), object_pairs_hook=strict_json_object)
        if not isinstance(value, dict):
            raise ValueError("candidate evidence must be a JSON object")
        return value
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as exc:
        raise SystemExit(f"candidate evidence is unavailable or invalid: {exc}") from exc


def load_generation_rows_file(path: Path) -> list[dict[str, Any]]:
    """Read only public-serving columns from an owner-only native query result.

    The candidate receipt and per-UUID projection are still checked before any
    CDN write. This input avoids passing the offline publisher password to the
    HTTP client used for the unrelated workshop export.
    """
    max_bytes = 64 * 1024 * 1024
    try:
        directory = path.parent
        directory_info = directory.lstat()
        if (
            not stat.S_ISDIR(directory_info.st_mode)
            or directory_info.st_uid != os.geteuid()
            or directory_info.st_mode & 0o077
        ):
            raise ValueError("generation rows directory must be owner-only")
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
        with os.fdopen(descriptor, "rb") as source:
            metadata = os.fstat(source.fileno())
            if (
                not stat.S_ISREG(metadata.st_mode)
                or metadata.st_uid != os.geteuid()
                or metadata.st_mode & 0o077
                or metadata.st_size <= 0
                or metadata.st_size > max_bytes
            ):
                raise ValueError("generation rows file must be owner-only and bounded")
            body = source.read(max_bytes + 1)
        if len(body) > max_bytes or not body.endswith(b"\n"):
            raise ValueError("generation rows file is incomplete or too large")
        rows: list[dict[str, Any]] = []
        for line in body.splitlines():
            if not line or len(rows) >= 100000:
                raise ValueError("generation rows file has an invalid row count")
            row = json.loads(line.decode("utf-8"), object_pairs_hook=strict_json_object)
            if not isinstance(row, dict) or set(row) != GENERATION_ROW_FIELDS:
                raise ValueError("generation row contains missing or private fields")
            for key, value in row.items():
                if key in {
                    "deduped_item_count", "withdrawal_revision",
                    "account_authority_revision", "category_authority_revision",
                }:
                    if type(value) is not int and not (isinstance(value, str) and value.isdecimal()):
                        raise ValueError("generation row contains an invalid count or revision")
                elif not isinstance(value, str):
                    raise ValueError("generation row contains an invalid public string")
            rows.append(row)
        if not rows:
            raise ValueError("generation rows file is empty")
        return rows
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as exc:
        raise SystemExit(f"generation rows input is unavailable or invalid: {exc}") from exc


def candidate_projection_json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def verify_candidate_preview(generation, authority, authority_hash, preview, rows):
    if (preview.get("schema") != CANDIDATE_PREVIEW_SCHEMA or preview.get("candidate_loaded") is not False
            or preview.get("generation") != generation or preview.get("previous_generation") != authority["generation"]
            or preview.get("parent_sha256") != authority_hash or generation <= authority["generation"]):
        raise SystemExit("candidate preview does not identify the active parent and a newer generation")
    source_sha = preview.get("source_sha256")
    if (not isinstance(source_sha, str) or not SHA256_RE.fullmatch(source_sha)
            or preview.get("public_rows_sha256") != hashlib.sha256(candidate_projection_json_bytes(rows)).hexdigest()
            or type(preview.get("row_count")) is not int or type(preview.get("visible_row_count")) is not int
            or not preview["row_count"] >= preview["visible_row_count"] >= len(rows) > 0):
        raise SystemExit("candidate preview public rows or counts differ from the captured source")


def candidate_projection_item(row: dict[str, Any]) -> dict[str, str]:
    def raw_string(key: str) -> str:
        value = row.get(key)
        if value is None:
            return ""
        if not isinstance(value, str):
            raise SystemExit("candidate CDN row contains a non-string source field")
        return value

    return {
        "source": raw_string("source"),
        "uuid": raw_string("uuid"),
        "user_uuid": raw_string("user_uuid"),
        "title": raw_string("title"),
        "content": raw_string("content"),
        "url": raw_string("url"),
        "created_at": raw_string("published_at")[:19],
        "updated_at": raw_string("updated_at")[:19],
        "source_type": raw_string("source_type"),
        "source_id": raw_string("source_id"),
        "source_name": raw_string("source_name"),
        "platform": raw_string("platform"),
    }


def verify_candidate_evidence(
    proof: dict[str, Any],
    rows: list[dict[str, Any]],
    receipt: dict[str, Any] | None,
    projection: dict[str, Any] | None,
) -> None:
    if not isinstance(receipt, dict) or not isinstance(projection, dict):
        raise SystemExit("candidate loader receipt and projection are required")
    if receipt.get("status") != "candidate_loaded" or receipt.get("generation") != proof["generation"]:
        raise SystemExit("candidate loader receipt does not identify the exported generation")
    if (
        type(receipt.get("row_count")) is not int
        or type(receipt.get("visible_row_count")) is not int
        or not receipt["row_count"] >= receipt["visible_row_count"] >= proof["item_count"] > 0
    ):
        raise SystemExit("candidate loader receipt has incomplete row counts")
    expected_projection_keys = {
        "schema", "generation", "source_sha256", "item_count", "identity_hash",
        "withdrawal_revision", "account_authority_revision", "category_authority_revision",
        "items", "projection_sha256",
    }
    if set(projection) != expected_projection_keys or projection.get("schema") != CANDIDATE_PROJECTION_SCHEMA:
        raise SystemExit("candidate CDN projection has an invalid schema")
    projection_digest = projection.get("projection_sha256")
    if not isinstance(projection_digest, str) or not SHA256_RE.fullmatch(projection_digest):
        raise SystemExit("candidate CDN projection digest is invalid")
    projected_body = {key: value for key, value in projection.items() if key != "projection_sha256"}
    if hashlib.sha256(candidate_projection_json_bytes(projected_body)).hexdigest() != projection_digest:
        raise SystemExit("candidate CDN projection digest does not match its contents")
    source_digest = receipt.get("source_sha256")
    if not isinstance(source_digest, str) or not SHA256_RE.fullmatch(source_digest) or projection.get("source_sha256") != source_digest:
        raise SystemExit("candidate source fingerprint does not match the loader receipt")
    if projection.get("generation") != proof["generation"]:
        raise SystemExit("candidate CDN projection generation does not match")
    for field in ("item_count", "withdrawal_revision", "account_authority_revision", "category_authority_revision"):
        value = proof[field]
        if type(receipt.get("cdn_item_count" if field == "item_count" else field)) is not int or type(projection.get(field)) is not int:
            raise SystemExit("candidate count or authority revision is invalid")
        if receipt["cdn_item_count" if field == "item_count" else field] != value or projection[field] != value:
            raise SystemExit("candidate count or authority revision differs from the exported generation")
    if receipt.get("cdn_identity_hash") != proof["identity_hash"] or projection.get("identity_hash") != proof["identity_hash"]:
        raise SystemExit("candidate CDN identities differ from the loaded generation")
    projected_items = projection.get("items")
    if not isinstance(projected_items, dict) or set(projected_items) != {row.get("uuid") for row in rows}:
        raise SystemExit("candidate CDN projection identities differ from exported rows")
    for row in rows:
        uuid = row["uuid"]
        item_digest = projected_items[uuid]
        actual_digest = hashlib.sha256(candidate_projection_json_bytes(candidate_projection_item(row))).hexdigest()
        if not isinstance(item_digest, str) or not SHA256_RE.fullmatch(item_digest) or item_digest != actual_digest:
            raise SystemExit("candidate CDN source row differs from the loaded generation")
    if receipt.get("cdn_projection_sha256") != projection_digest:
        raise SystemExit("candidate CDN projection does not match the loader receipt")


def digest_sql(limit: int) -> str:
    suffix = f"\nLIMIT {int(limit)}" if limit and limit > 0 else ""
    return f"""
SELECT toString(digest_uuid) AS uuid,
       digest_id,
       toString(digest_date) AS digest_date,
       source_type,
       source_id,
       source_name,
       platform,
       source_url,
       title,
       summary,
       toString(source_items_json) AS source_items_json,
       toInt64(deduped_item_count) AS deduped_item_count,
       formatDateTime(d.created_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul') AS published_at,
       formatDateTime(updated_at, '%Y-%m-%d %H:%i:%S') AS updated_at
  FROM Data_R_Community_Service.v_r_community_daily_digest_latest AS d
 WHERE notEmpty(summary)
 ORDER BY digest_date DESC, updated_at DESC{suffix}
 FORMAT JSONEachRow
"""


def notebook_sql(limit: int, *, display_ids: list[str] | None = None) -> str:
    suffix = f"\nLIMIT {int(limit)}" if limit and limit > 0 else ""
    display = display_ids is not None
    source_display = ", JSONExtractRaw(ifNull(data_meta, '{}'), 'editorial_locales') AS editorial_locales" if display else ""
    if display:
        if not display_ids or any(normalize_uuid(uid) != uid for uid in display_ids):
            raise ValueError("Notebook display query requires canonical Notebook IDs")
        notebook_ids = ", ".join(f"toUUID('{uid}')" for uid in display_ids)
        source_scope = f"AND uuid IN ({notebook_ids})"
        display_fields = """,
       JSONExtractString(n.editorial_locales, 'schema') AS editorial_schema,
       JSONExtractString(n.editorial_locales, 'source_sha256') AS editorial_source_sha256,
       arrayMap(edition -> [edition.1, JSONExtractString(edition.2, 'title'),
                            JSONExtractString(edition.2, 'description')],
                JSONExtractKeysAndValuesRaw(n.editorial_locales, 'variants')) AS editorial_display"""
    else:
        source_scope = display_fields = ""
    time_zone = ", 'Asia/Seoul'" if display else ""
    return f"""
SELECT toString(n.uuid) AS uuid,
       toString(n.uuid_user) AS user_uuid,
       if(isNull(n.uuid_share), toString(n.uuid), toString(n.uuid_share)) AS share_uuid,
       coalesce(nullIf(n.title, ''), '제목 없음') AS title,
       coalesce(n.description, '') AS description,
       formatDateTime(n.created_at, '%Y-%m-%d %H:%i:%S'{time_zone}) AS published_at,
       if(isNull(n.updated_at), '', formatDateTime(n.updated_at, '%Y-%m-%d %H:%i:%S'{time_zone})) AS updated_at,
       concat('/webr/notebook/view/', if(isNull(n.uuid_share), toString(n.uuid), toString(n.uuid_share)), '/') AS url{display_fields}
  FROM
  (
      SELECT *
        FROM
        (
            SELECT *,
                   row_number() OVER
                   (
                       PARTITION BY uuid
                       ORDER BY if(ifNull(active, 0) = 1, 0, 1) ASC,
                                ifNull(updated_at, created_at) DESC
                   ) AS rn,
                   argMax(
                       JSONExtractString(ifNull(updated_log, '{{}}'), 'action'),
                       ifNull(updated_at, created_at)
                   ) OVER (PARTITION BY uuid) AS latest_action
              FROM
              (
                  -- CDN is the public read source, so export from every physical
                  -- replica and deduplicate exact copies. A lagging randomly chosen
                  -- replica must not make a newly published Notebook disappear.
                  SELECT DISTINCT
                         uuid, uuid_share, uuid_user, title, description,
                         share, active, created_at, updated_at, updated_log{source_display}
                    FROM clusterAllReplicas('statground_cluster', 'webr_webr', 'notebook_local')
                   WHERE uuid_user = toUUID('{NOTEBOOK_BOT_UUID}')
                         {source_scope}
              ) AS replica_versions
        ) AS ranked_versions
       WHERE rn = 1
         AND ifNull(active, 0) = 1
         AND latest_action != 'delete'
  ) AS n
 WHERE coalesce(n.active, 0) = 1
   AND coalesce(n.share, 0) = 1
 ORDER BY n.created_at DESC{suffix}
 FORMAT JSONEachRow
"""


def workshop_sql(limit: int) -> str:
    suffix = f"\nLIMIT {int(limit)}" if limit and limit > 0 else ""
    return f"""
SELECT toString(w.uuid) AS uuid,
       ifNull(w.slug, '') AS slug,
       w.title AS title,
       ifNull(w.subtitle, '') AS subtitle,
       ifNull(w.summary, '') AS summary,
       ifNull(w.description, '') AS description,
       ifNull(w.cover_image_url, '') AS cover_image_url,
       ifNull(w.venue, '') AS venue,
       if(isNull(w.starts_at), '', formatDateTime(w.starts_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul')) AS starts_at,
       if(isNull(w.ends_at), '', formatDateTime(w.ends_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul')) AS ends_at,
       if(isNull(w.capacity), 0, toUInt64(w.capacity)) AS capacity,
       w.status AS status,
       w.registration_mode AS registration_mode,
       if(isNull(w.member_product_uuid), '', toString(w.member_product_uuid)) AS member_product_uuid,
       ifNull(mp.title, '') AS member_product_title,
       ifNull(toInt64(mp.price), 0) AS member_price,
       if(isNull(w.nonmember_product_uuid), '', toString(w.nonmember_product_uuid)) AS nonmember_product_uuid,
       ifNull(np.title, '') AS nonmember_product_title,
       ifNull(toInt64(np.price), 0) AS nonmember_price,
       toUInt8(w.active) AS active,
       toInt32(w.sort_order) AS sort_order,
       ifNull(stats.paid_count, 0) AS paid_count,
       ifNull(stats.total_count, 0) AS total_count,
       ifNull(stats.paid_amount, 0) AS paid_amount,
       if(w.latest_version_at >= now64(3, 'Asia/Seoul') - toIntervalDay(7), 1, 0) AS is_new,
       formatDateTime(w.latest_version_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul') AS updated_at
  FROM webr_workshop.v_workshop AS w
  LEFT JOIN webr_code.product AS mp ON mp.uuid = w.member_product_uuid
  LEFT JOIN webr_code.product AS np ON np.uuid = w.nonmember_product_uuid
  LEFT JOIN
  (
      SELECT
             uuid_workshop,
             countIf(status = 'paid') AS paid_count,
             count() AS total_count,
             sumIf(amount, status = 'paid') AS paid_amount
        FROM webr_workshop.registration
       GROUP BY uuid_workshop
  ) AS stats ON stats.uuid_workshop = w.uuid
 WHERE w.active = 1
 ORDER BY w.sort_order ASC, w.starts_at DESC, w.title ASC{suffix}
 FORMAT JSONEachRow
"""


def workshop_event_sql(limit: int) -> str:
    from publish_webr_community_editorial import WORKSHOP_SOURCE

    suffix = f"\nLIMIT {int(limit)}" if limit and limit > 0 else ""
    return f"""
SELECT external_id,
       source_id,
       source_name,
       source_type,
       platform,
       tags_json,
       source_url,
       canonical_url,
       title,
       summary,
       if(isNull(original_published_at), '', formatDateTime(original_published_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul')) AS published_at,
       formatDateTime(collected_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul') AS collected_at,
       toUInt64OrZero(extract(concat(title, ' ', canonical_url, ' ', summary), '([12][0-9]{{3}})')) AS event_year
  FROM Data_R_Community_Service.v_r_community_latest_dedup
 WHERE notEmpty(title)
   AND notEmpty(canonical_url)
   AND (
          (
              source_id = '{R_PROJECT_CONFERENCE_ID}'
              AND title NOT IN ('local copy', 'R: Conferences')
              AND (
                     positionCaseInsensitiveUTF8(concat(title, ' ', canonical_url, ' ', summary), 'useR') > 0
                     OR positionCaseInsensitiveUTF8(concat(title, ' ', canonical_url, ' ', summary), 'DSC') > 0
                     OR positionCaseInsensitiveUTF8(concat(title, ' ', canonical_url, ' ', summary), 'R/Basel') > 0
                     OR positionCaseInsensitiveUTF8(concat(title, ' ', canonical_url, ' ', summary), 'R Summit') > 0
                  )
          )
          OR source_id = '{POSIT_COMMUNITY_EVENTS_ID}'
          OR source_id = '{WORKSHOP_SOURCE}'
          OR (
                 platform = 'posit-community'
                 AND has(JSONExtract(tags_json, 'Array(String)'), '{POSIT_COMMUNITY_EVENT_TAG}')
             )
       )
 ORDER BY event_year DESC,
          published_at DESC,
          collected_at DESC,
          title ASC{suffix}
 SETTINGS distributed_product_mode = 'global'
 FORMAT JSONEachRow
"""


def workshop_post_sql(limit: int) -> str:
    suffix = f"\nLIMIT {int(limit)}" if limit and limit > 0 else ""
    return f"""
SELECT external_id,
       source_id,
       source_name,
       source_url,
       canonical_url,
       title,
       summary,
       if(isNull(original_published_at), '', formatDateTime(original_published_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul')) AS published_at,
       formatDateTime(collected_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul') AS collected_at
  FROM Data_R_Community_Service.v_r_community_latest_dedup
 WHERE source_id = 'mastodon:account:user-conf'
   AND notEmpty(canonical_url)
 ORDER BY published_at DESC,
          collected_at DESC,
          title ASC{suffix}
 SETTINGS distributed_product_mode = 'global'
 FORMAT JSONEachRow
"""


def community_payload_path(language: str, kind: str, uuid: str, published_at: str) -> str:
    year, month = published_year_month(published_at)
    return f"community/{language}/{kind}/{year}/{month}/{uuid}.json"


def workshop_payload_path(language: str, uuid: str, published_at: str) -> str:
    year, month = published_year_month(published_at)
    return f"community/{language}/workshop/{year}/{month}/{safe_path_id(uuid)}.json"


def workshop_catalog_item(row: dict[str, Any], language: str) -> dict[str, Any]:
    uuid = text(row.get("uuid"))
    slug = text(row.get("slug"))
    board_key = first_text(slug, uuid)
    starts_at = text(row.get("starts_at"))
    updated_at = text(row.get("updated_at"))
    return {
        "uuid": uuid,
        "slug": slug,
        "board_key": board_key,
        "language": language,
        "published_at": starts_at,
        "updated_at": updated_at,
        "path": "",
        "base_url": "",
        "title": text(row.get("title")),
        "subtitle": text(row.get("subtitle")),
        "summary": text(row.get("summary")),
        "description": text(row.get("description")),
        "cover_image_url": text(row.get("cover_image_url")),
        "venue": text(row.get("venue")),
        "starts_at": starts_at,
        "ends_at": text(row.get("ends_at")),
        "capacity": int_value(row.get("capacity")),
        "status": text(row.get("status")),
        "registration_mode": text(row.get("registration_mode")),
        "member_product_uuid": text(row.get("member_product_uuid")),
        "member_product_title": text(row.get("member_product_title")),
        "member_price": int_value(row.get("member_price")),
        "nonmember_product_uuid": text(row.get("nonmember_product_uuid")),
        "nonmember_product_title": text(row.get("nonmember_product_title")),
        "nonmember_price": int_value(row.get("nonmember_price")),
        "active": bool_value(row.get("active")),
        "sort_order": int_value(row.get("sort_order")),
        "paid_count": int_value(row.get("paid_count")),
        "total_count": int_value(row.get("total_count")),
        "paid_amount": int_value(row.get("paid_amount")),
        "external": False,
        "source_id": "",
        "source_name": "",
        "source_type": "",
        "source_url": "",
        "canonical_url": "",
        "external_id": "",
        "source_note": "",
        "is_new": bool_value(row.get("is_new")),
        "url": "",
    }


def workshop_event_item(row: dict[str, Any], language: str) -> dict[str, Any]:
    from publish_webr_community_editorial import (
        WORKSHOP_EXTERNAL_ID,
        WORKSHOP_SOURCE,
        approved_selection,
        workshop_schedule,
    )

    title = text(row.get("title"))
    summary = text(row.get("summary"))
    canonical_url = text(row.get("canonical_url"))
    board_key = classify_r_conference_key(" ".join([title, summary, canonical_url]))
    source_id = text(row.get("source_id"))
    external_id = text(row.get("external_id"))
    published_at = first_text(row.get("published_at"), row.get("collected_at"))
    editorial = None
    starts_at, ends_at = "", ""
    if source_id == WORKSHOP_SOURCE:
        editorial = approved_selection()["workshop"]
        if external_id != WORKSHOP_EXTERNAL_ID or canonical_url != editorial["canonical_url"]:
            raise ValueError("editorial workshop differs from the approved occurrence")
        board_key = editorial["slug"]
        title, summary = editorial["title"], editorial["summary"]
        starts_at, ends_at = workshop_schedule(editorial)
    if not board_key:
        if not is_posit_workshop_event_row(row) or not external_id:
            return {}
        start_at, end_at = event_date_range_from_text(" ".join([title, summary, canonical_url]))
        event_hash = hashlib.sha256(("posit-community-event:" + external_id).encode("utf-8")).hexdigest()[:24]
        board_key = "posit-event-" + event_hash
        description = first_text(summary, title)
        return {
            "uuid": board_key,
            "slug": board_key,
            "board_key": board_key,
            "language": language,
            "published_at": first_text(start_at, published_at),
            "updated_at": text(row.get("collected_at")),
            "path": "",
            "base_url": "",
            "title": title,
            "subtitle": first_text(row.get("source_name"), "Posit Community event"),
            "summary": summary,
            "description": description,
            "cover_image_url": "",
            "venue": event_venue_from_text(summary),
            "starts_at": start_at,
            "ends_at": end_at,
            "capacity": 0,
            "status": "published",
            "registration_mode": "external",
            "member_product_uuid": "",
            "member_product_title": "",
            "member_price": 0,
            "nonmember_product_uuid": "",
            "nonmember_product_title": "",
            "nonmember_price": 0,
            "active": True,
            "sort_order": 70,
            "paid_count": 0,
            "total_count": 0,
            "paid_amount": 0,
            "external": True,
            "source_id": source_id,
            "source_name": text(row.get("source_name")),
            "source_type": text(row.get("source_type")),
            "source_url": text(row.get("source_url")),
            "canonical_url": canonical_url,
            "external_id": text(row.get("external_id")),
            "source_note": "Posit Community Conferences & Events category",
            "is_new": False,
            "url": "",
        }
    return {
        "uuid": board_key,
        "slug": board_key,
        "board_key": board_key,
        "language": language,
        "published_at": published_at,
        "updated_at": text(row.get("collected_at")),
        "path": "",
        "base_url": "",
        "title": title,
        "subtitle": "useR! conference · LatinR" if editorial else "R Project conference",
        "summary": summary,
        "description": summary,
        "cover_image_url": "",
        "venue": editorial["venue"] if editorial else "",
        "starts_at": starts_at,
        "ends_at": ends_at,
        "capacity": 0,
        "status": "published",
        "registration_mode": "external",
        "member_product_uuid": "",
        "member_product_title": "",
        "member_price": 0,
        "nonmember_product_uuid": "",
        "nonmember_product_title": "",
        "nonmember_price": 0,
        "active": True,
        "sort_order": 80,
        "paid_count": 0,
        "total_count": 0,
        "paid_amount": 0,
        "external": True,
        "source_id": source_id,
        "source_name": text(row.get("source_name")),
        "source_type": text(row.get("source_type")),
        "source_url": text(row.get("source_url")),
        "canonical_url": canonical_url,
        "external_id": text(row.get("external_id")),
        "source_note": "",
        "is_new": False,
        "url": "",
    }


def is_posit_workshop_event_row(row: dict[str, Any]) -> bool:
    if text(row.get("source_id")) == POSIT_COMMUNITY_EVENTS_ID:
        return True
    if text(row.get("platform")).lower() != "posit-community":
        return False
    try:
        tags = json.loads(text(row.get("tags_json")))
    except (ValueError, TypeError):
        return False
    return isinstance(tags, list) and POSIT_COMMUNITY_EVENT_TAG in tags


def r_project_conference_fallback_items(language: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for key, title, series, venue, starts_at, ends_at, canonical_url, note in R_PROJECT_CONFERENCE_FALLBACKS:
        items.append({
            "uuid": key,
            "slug": key,
            "board_key": key,
            "language": language,
            "published_at": starts_at,
            "updated_at": "",
            "path": f"community/{language}/workshop/curated/{safe_path_id(key)}.json",
            "base_url": "",
            "title": title,
            "subtitle": series,
            "summary": "R Project conferences entry.",
            "description": ("R Project conferences entry.\n\n" + note).strip(),
            "cover_image_url": "",
            "venue": venue,
            "starts_at": starts_at,
            "ends_at": ends_at,
            "capacity": 0,
            "status": "published",
            "registration_mode": "external",
            "member_product_uuid": "",
            "member_product_title": "",
            "member_price": 0,
            "nonmember_product_uuid": "",
            "nonmember_product_title": "",
            "nonmember_price": 0,
            "active": True,
            "sort_order": 80,
            "paid_count": 0,
            "total_count": 0,
            "paid_amount": 0,
            "external": True,
            "source_id": R_PROJECT_CONFERENCE_ID,
            "source_name": "R Project conferences",
            "source_type": "official_events",
            "source_url": "https://www.r-project.org/conferences/",
            "canonical_url": canonical_url,
            "external_id": "r-project-conference:" + key,
            "source_note": note,
            "is_new": False,
            "url": f"/workshop/read/{urllib.parse.quote(key)}/",
        })
    return items


def add_r_project_conference_fallbacks(
    manifest_items: dict[str, dict[str, Any]],
    payloads: dict[str, tuple[str, dict[str, Any]]],
    posts_by_workshop: dict[str, list[dict[str, Any]]],
    language: str,
) -> None:
    for item in r_project_conference_fallback_items(language):
        uuid = item["uuid"]
        if uuid in manifest_items:
            continue
        rel_path = item["path"]
        posts = posts_by_workshop.get(item["board_key"], [])
        payloads["workshop:" + uuid] = (rel_path, {"schema": WORKSHOP_CONTENT_SCHEMA, "workshop": item, "posts": posts})
        manifest_items[uuid] = item


def apply_reviewed_workshop_covers(items: dict[str, dict[str, Any]]) -> None:
    path = Path(__file__).resolve().parents[1] / "config" / "webr_workshop_covers.json"
    revisions = json.loads(path.read_bytes())
    commit = revisions["asset_commit"]
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("workshop cover assets require a full CDN commit")
    base_url = f"https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@{commit}"
    for uuid, cover in revisions["covers"].items():
        digest = cover["sha256"]
        if not re.fullmatch(r"rconf-[a-z0-9-]+", uuid) or not SHA256_RE.fullmatch(digest):
            raise ValueError("invalid workshop cover identity or digest")
        item = items.get(uuid)
        if (
            item
            and item["source_id"] == cover["source_id"]
            and item["canonical_url"] == cover["canonical_url"]
            and not item["cover_image_url"]
        ):
            # Detail payloads and the catalog share the same item dictionaries.
            item["cover_image_url"] = f"{base_url}/community/ko/workshop/cover/{uuid}-{digest[:12]}.webp"


def event_date_range_from_text(value: str) -> tuple[str, str]:
    normalized = text(value)
    if not normalized:
        return "", ""
    iso_match = re.search(r"\b([12][0-9]{3})[-/.](0?[1-9]|1[0-2])[-/.](0?[1-9]|[12][0-9]|3[01])\b", normalized)
    if iso_match:
        return format_event_datetime(int(iso_match.group(1)), int(iso_match.group(2)), int(iso_match.group(3))), ""
    year_match = re.search(r"\b([12][0-9]{3})\b", normalized)
    fallback_year = int(year_match.group(1)) if year_match else datetime.now().year
    month_pattern = (
        r"\b("
        r"Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|"
        r"Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?"
        r")\.?\s+([0-9]{1,2})(?:\s*(?:-|–|—|to)\s*([0-9]{1,2}))?(?:,?\s*([12][0-9]{3}))?"
    )
    month_match = re.search(month_pattern, normalized, re.IGNORECASE)
    if not month_match:
        return "", ""
    month_key = month_match.group(1).lower().rstrip(".")
    month = MONTH_LOOKUP.get(month_key[:3], MONTH_LOOKUP.get(month_key, 0))
    if not month:
        return "", ""
    year = int(month_match.group(4)) if month_match.group(4) else fallback_year
    day = int(month_match.group(2))
    end_day = int(month_match.group(3)) if month_match.group(3) else 0
    start = format_event_datetime(year, month, day)
    end = format_event_datetime(year, month, end_day, end_of_day=True) if end_day else ""
    return start, end


def format_event_datetime(year: int, month: int, day: int, *, end_of_day: bool = False) -> str:
    try:
        parsed = datetime(year, month, day, 23 if end_of_day else 0, 59 if end_of_day else 0, 59 if end_of_day else 0)
    except ValueError:
        return ""
    return parsed.strftime("%Y-%m-%d %H:%M:%S")


def event_venue_from_text(value: str) -> str:
    body = " ".join(text(value).split())
    if not body:
        return ""
    match = re.search(r"Location:\s*(.*?)(?:\s+Date:|\s+Register|\s+Description\b|$)", body, re.IGNORECASE)
    if match:
        return text(match.group(1))[:160]
    if re.search(r"\bonline\b", body, re.IGNORECASE):
        return "Online"
    return ""


def workshop_post_item(row: dict[str, Any]) -> dict[str, Any]:
    title = text(row.get("title"))
    content = text(row.get("summary"))
    canonical_url = text(row.get("canonical_url"))
    workshop_key = classify_r_conference_key(" ".join([title, content, canonical_url])) or USE_R2026_WORKSHOP_KEY
    if not title or title.startswith("http://") or title.startswith("https://"):
        title = first_text_line(content, 120)
    if not title:
        title = "useR! conference update"
    created_at = first_text(row.get("published_at"), row.get("collected_at"))
    external_id = text(row.get("external_id"))
    uuid = "import-" + hashlib.sha256(("workshop-board-import:" + external_id + ":" + canonical_url).encode("utf-8")).hexdigest()[:24]
    return {
        "uuid": uuid,
        "workshop_key": workshop_key,
        "title": title,
        "content": content,
        "author_uuid": R_PROJECT_BOT_UUID,
        "author_name": R_PROJECT_BOT_NAME,
        "author_role": R_PROJECT_BOT_ROLE,
        "source_id": text(row.get("source_id")),
        "source_name": text(row.get("source_name")),
        "source_url": text(row.get("source_url")),
        "canonical_url": canonical_url,
        "external_id": external_id,
        "created_at": created_at,
        "updated_at": "",
        "active": True,
        "imported": True,
        "is_new": False,
    }


def classify_r_conference_key(value: str) -> str:
    lower = text(value).lower()
    if not lower:
        return ""
    if "r/basel" in lower or "r-basel" in lower:
        return "rconf-r-basel-2023"
    match = re.search(r"r summit\s*([12][0-9]{3})", lower)
    if match:
        return "rconf-r-summit-" + match.group(1)
    match = re.search(r"user!?\s*([12][0-9]{3})", lower)
    if match:
        return "rconf-user-" + match.group(1)
    match = re.search(r"user([12][0-9]{3})", lower)
    if match:
        return "rconf-user-" + match.group(1)
    match = re.search(r"dsc[-/\s]*([12][0-9]{3})", lower)
    if match:
        return "rconf-dsc-" + match.group(1)
    return ""


def canonical_workshop_posts(
    items: dict[str, dict[str, Any]], posts: dict[str, list[dict[str, Any]]]
) -> dict[str, list[dict[str, Any]]]:
    referenced = {
        text(item.get("board_key"))
        for item in items.values()
        if text(item.get("board_key"))
    }
    return {
        key: sorted(posts.get(key, []), key=go_canonical_json_bytes)
        for key in sorted(referenced)
        if posts.get(key)
    }


def workshop_export_proof(
    items: dict[str, dict[str, Any]], posts: dict[str, list[dict[str, Any]]]
) -> dict[str, Any]:
    if not items:
        raise SystemExit("workshop export is empty")
    normalized_posts = canonical_workshop_posts(items, posts)
    post_count = sum(len(values) for values in normalized_posts.values())
    if post_count <= 0:
        raise SystemExit("workshop export has no source posts")
    identities = sorted(items)
    content_hash = hashlib.sha256(
        go_canonical_json_bytes({"items": items, "posts": normalized_posts})
    ).hexdigest()
    return {
        "complete": True,
        "item_count": len(items),
        "post_count": post_count,
        "identity_hash": hashlib.sha256("\n".join(identities).encode("utf-8")).hexdigest(),
        "content_hash": content_hash,
        "catalog_token": content_hash,
    }


def first_text_line(value: str, max_len: int) -> str:
    for line in text(value).splitlines():
        line = line.strip()
        if line:
            return line[:max_len] if max_len > 0 else line
    return ""


def encrypted_doc_uuid(payload: dict[str, Any], fallback: str) -> str:
    for key in ("item", "workshop"):
        value = payload.get(key)
        if isinstance(value, dict):
            uuid = text(value.get("uuid"))
            if uuid:
                return uuid
    return text(fallback)


def load_env(path: Path) -> dict[str, str]:
    env = dict(os.environ)
    if not path.exists():
        return env
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("\"'")
        if key and not env.get(key):
            env[key] = value
    return env


def content_secret(env: dict[str, str]) -> str:
    for key in ("R_ECOSYSTEM_CONTENT_KEY", "WEBR_R_ECOSYSTEM_CONTENT_KEY"):
        value = env.get(key, "").strip()
        if value:
            return value
    raise SystemExit("R_ECOSYSTEM_CONTENT_KEY is not configured; refusing to reuse an application session secret")


def derive_key(secret: str) -> bytes:
    return hashlib.sha256((secret.strip() + "\0" + KEY_PURPOSE).encode("utf-8")).digest()


def community_document_bytes(plain: dict[str, Any]) -> bytes:
    return json.dumps(plain, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def encrypt_document(plain: dict[str, Any], key: bytes, rel_path: str, language: str, uuid: str) -> dict[str, Any]:
    plaintext = community_document_bytes(plain)
    nonce = hmac.new(key, normalize_path(rel_path).encode("utf-8") + b"\0" + plaintext, hashlib.sha256).digest()[:12]
    ciphertext = AESGCM(key).encrypt(nonce, plaintext, normalize_path(rel_path).encode("utf-8"))
    doc = {
        "schema": ENCRYPTED_SCHEMA,
        "alg": "AES-256-GCM",
        "kdf": "SHA256(secret+purpose:v1)",
        "language": language,
        "path": normalize_path(rel_path),
        "nonce": b64url(nonce),
        "ciphertext": b64url(ciphertext),
    }
    if uuid:
        doc["uuid"] = uuid
    return doc


def fetch_json_rows(env: dict[str, str], sql: str, query_name: str = "community") -> list[dict[str, Any]]:
    user = env.get("CLICKHOUSE_USER", "").strip()
    password = env.get("CLICKHOUSE_PASSWORD", "")
    if not user:
        raise SystemExit("ClickHouse connection environment is incomplete")
    url = build_clickhouse_url(
        env,
        default_format="JSONEachRow",
        max_execution_time=env.get("WEBR_COMMUNITY_CDN_CH_MAX_EXECUTION_TIME", "120"),
        max_threads=env.get("WEBR_COMMUNITY_CDN_CH_MAX_THREADS", "2"),
    )
    request = urllib.request.Request(url, data=sql.encode("utf-8"), method="POST")
    request.add_header("Authorization", "Basic " + base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii"))
    request.add_header("Content-Type", "text/plain; charset=utf-8")
    try:
        with urllib.request.urlopen(request, timeout=int(env.get("WEBR_COMMUNITY_CDN_HTTP_TIMEOUT", "150"))) as response:
            body = response.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        detail = exc.read(800).decode("utf-8", errors="replace")
        category = clickhouse_error_category(detail)
        raise ClickHouseExportError(query_name, exc.code, category, detail) from exc
    except urllib.error.URLError as exc:
        raise ClickHouseExportError(query_name, 0, "CLICKHOUSE_NETWORK", str(exc)) from exc
    except http.client.IncompleteRead as exc:
        raise ClickHouseExportError(query_name, 0, "INCOMPLETE_READ", str(exc)) from exc
    except http.client.HTTPException as exc:
        raise ClickHouseExportError(query_name, 0, "HTTP_CLIENT_ERROR", str(exc)) from exc
    except TimeoutError as exc:
        raise ClickHouseExportError(query_name, 0, "TIMEOUT_EXCEEDED", str(exc)) from exc
    except OSError as exc:
        raise ClickHouseExportError(query_name, 0, "CLICKHOUSE_NETWORK", str(exc)) from exc
    rows: list[dict[str, Any]] = []
    for line in body.splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def write_json_atomic(path: Path, data: dict[str, Any]) -> None:
    body = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
    write_bytes_atomic(path, body)


def write_bytes_atomic(path: Path, body: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("wb", dir=path.parent, delete=False) as tmp:
        tmp.write(body)
        tmp_path = Path(tmp.name)
    tmp_path.replace(path)


def prune_stale_notebook_payloads(cdn_root: Path, language: str, current_payload_paths: set[str]) -> int:
    notebook_root = cdn_root / "community" / language / "notebook"
    if not notebook_root.exists():
        return 0
    pruned = 0
    for path in notebook_root.rglob("*.json"):
        rel_path = path.relative_to(cdn_root).as_posix()
        if rel_path in current_payload_paths:
            continue
        path.unlink()
        pruned += 1
    return pruned


def published_year_month(value: str) -> tuple[str, str]:
    match = DATE_RE.search(value or "")
    if match:
        return match.group(1), match.group(2)
    now = datetime.now()
    return f"{now.year:04d}", f"{now.month:02d}"


def normalize_uuid(value: Any) -> str:
    value = text(value).lower()
    if UUID_RE.match(value):
        return value
    return ""


def normalize_language(value: str) -> str:
    value = (value or "ko").strip().lower()
    return value or "ko"


def normalize_path(value: str) -> str:
    return "/".join(part for part in value.strip().strip("/").split("/") if part)


def first_text(*values: Any) -> str:
    for value in values:
        value = text(value)
        if value:
            return value
    return ""


def int_value(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def bool_value(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    return text(value).lower() in {"1", "true", "t", "yes", "y"}


def safe_path_id(value: Any) -> str:
    raw = text(value)
    safe = SAFE_ID_RE.sub("-", raw).strip("-._")
    if safe:
        return safe
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


if __name__ == "__main__":
    sys.exit(main())
