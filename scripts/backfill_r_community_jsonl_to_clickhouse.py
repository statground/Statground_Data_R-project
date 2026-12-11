#!/usr/bin/env python3
"""Insert collected R Community JSONL rows directly into ClickHouse raw table."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import sys
import urllib.error
import urllib.request
import uuid
from collections.abc import Iterable
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from clickhouse_http import build_clickhouse_url


KST = ZoneInfo("Asia/Seoul")
TARGET_TABLE = "Data_R_Community_Raw.r_community_item_raw"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", default=".env", help="env file with ClickHouse credentials")
    parser.add_argument("--jsonl", default="data/collected/r/latest.jsonl", help="collector JSONL path")
    parser.add_argument("--dry-run", action="store_true", help="build rows but do not insert")
    parser.add_argument("--verify-rss-archive", type=Path, help="verify a local RSS recovery archive before DB reconciliation")
    args = parser.parse_args()

    if args.verify_rss_archive is not None:
        try:
            proof = verify_rss_archive(args.verify_rss_archive)
        except (KeyError, OSError, TypeError, ValueError) as exc:
            raise SystemExit(f"RSS recovery archive verification failed: {exc}") from exc
        print(json.dumps(proof))
        return 0

    env = load_env(Path(args.env))
    rows = load_jsonl(Path(args.jsonl))
    candidates = [to_raw_row(row) for row in rows if text(row.get("external_id"))]
    existing_external, existing_events = load_existing_keys(env, candidates)
    prepared = [
        row
        for row in candidates
        if row["external_id"] not in existing_external and row["event_id"] not in existing_events
    ]
    if args.dry_run:
        existing_count = len(candidates) - len(prepared)
        print(json.dumps({"input_rows": len(rows), "existing": existing_count, "insertable": len(prepared)}, ensure_ascii=False))
        return 0
    if prepared:
        insert_rows(env, prepared)
    existing_count = len(candidates) - len(prepared)
    print(json.dumps({"input_rows": len(rows), "existing": existing_count, "inserted": len(prepared)}, ensure_ascii=False))
    return 0


def verify_rss_archive(root: Path) -> dict[str, Any]:
    import feedparser

    from collect_r_sources import canonicalize_url, compact_text, entry_datetime, html_to_text, make_external_id

    manifest = json.loads((root / "coverage.json").read_text(encoding="utf-8"))
    first_day, last_day = (date.fromisoformat(value) for value in manifest["period_kst"])
    if last_day < first_day:
        raise ValueError("invalid archive date range")

    items_path = root / "l1/latest.jsonl"
    items_payload = items_path.read_bytes()
    items_sha256 = hashlib.sha256(items_payload).hexdigest()
    if items_sha256 != manifest["l1_sha256"]:
        raise ValueError("normalized row file hash mismatch")
    items = parse_jsonl(items_path, items_payload.decode("utf-8").splitlines())
    if len(items) != manifest["l1_rows"] or not items:
        raise ValueError("normalized row count mismatch or empty archive")

    receipts: dict[str, dict[str, Any]] = {}
    objects: dict[str, list[Any]] = {}
    for path in sorted((root / "inbound").glob("*.json")):
        receipt = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(receipt, dict):
            raise ValueError("invalid source receipt")
        digest = receipt.get("rss_payload_sha256")
        expected_object = f"l0/{digest}.xml"
        if (
            receipt.get("schema") != "webr.rss_capture.v1"
            or receipt.get("status") != 200
            or receipt.get("rss_capture_id") != path.stem
            or not isinstance(digest, str)
            or not re.fullmatch(r"[a-f0-9]{64}", digest)
            or receipt.get("object_path") != expected_object
        ):
            raise ValueError("invalid source receipt")
        if digest not in objects:
            payload = (root / expected_object).read_bytes()
            if hashlib.sha256(payload).hexdigest() != digest:
                raise ValueError("original feed object hash mismatch")
            objects[digest] = feedparser.parse(payload).entries
        receipts[path.stem] = receipt
    if len(receipts) != manifest["inbound_receipts"] or len(objects) != manifest["l0_payloads"]:
        raise ValueError("source receipt or object count mismatch")

    feed_entries: dict[str, set[tuple[str, str, str, str]]] = {}
    for capture_id, receipt in receipts.items():
        entries = feed_entries[capture_id] = set()
        for entry in objects[receipt["rss_payload_sha256"]]:
            link = entry.get("link") or entry.get("id") or receipt["url"]
            native_id = entry.get("id") or entry.get("guid") or link
            title = compact_text(html_to_text(entry.get("title") or link))[:500]
            published_at = entry_datetime(entry)
            if published_at:
                entries.add((native_id, link, title, published_at))

    external_ids: set[str] = set()
    covered_days: set[date] = set()
    for item in items:
        external_id = text(item.get("external_id"))
        raw = item.get("raw")
        if not external_id or external_id in external_ids or not isinstance(raw, dict):
            raise ValueError("invalid or repeated normalized identity")
        capture_id = text(raw.get("rss_capture_id"))
        receipt = receipts.get(capture_id)
        if (
            receipt is None or raw.get("collector") != "rss"
            or raw.get("rss_payload_sha256") != receipt.get("rss_payload_sha256")
            or item.get("source_id") != receipt.get("source_id")
            or raw.get("feed_url") != receipt.get("url")
        ):
            raise ValueError("normalized row source receipt mismatch")
        posted_at = datetime.fromisoformat(text(item.get("published_at")).replace("Z", "+00:00"))
        if posted_at.utcoffset() is None:
            raise ValueError("publication timestamp lacks an offset")
        posted_day = posted_at.astimezone(KST).date()
        if not first_day <= posted_day <= last_day:
            raise ValueError("publication date outside archive range")
        native_id = text(raw.get("entry_id"))
        link = text(raw.get("link"))
        if (
            (native_id, link, text(item.get("title")), posted_at.astimezone(KST).isoformat(timespec="seconds"))
            not in feed_entries[capture_id]
            or external_id != make_external_id(receipt["source_id"], native_id)
            or item.get("canonical_url") != canonicalize_url(link)
        ):
            raise ValueError("normalized entry does not match the captured feed")
        external_ids.add(external_id)
        covered_days.add(posted_day)

    return {
        "state": "verified_local_archive",
        "inbound_receipts": len(receipts),
        "l0_payloads": len(objects),
        "l1_rows": len(items),
        "l1_sha256": items_sha256,
        "days_with_candidates": len(covered_days),
        "dates_without_candidates": [
            current.isoformat()
            for offset in range((last_day - first_day).days + 1)
            if (current := first_day + timedelta(days=offset)) not in covered_days
        ],
    }


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    with path.open(encoding="utf-8") as fp:
        return parse_jsonl(path, fp)


def parse_jsonl(path: Path, lines: Iterable[str]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for line_no, line in enumerate(lines, 1):
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError as exc:
            raise SystemExit(f"{path}:{line_no}: invalid JSONL: {exc}") from exc
        if isinstance(row, dict):
            out.append(row)
    return out


def to_raw_row(row: dict[str, Any]) -> dict[str, Any]:
    payload_json = json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
    external_id = text(row.get("external_id"))
    event_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"r-community-jsonl-backfill:{external_id}:{payload_hash}"))
    now_text = now_kst_text()
    collected_at = datetime_text(row.get("collected_at")) or now_text
    return {
        "uuid": event_uuid,
        "event_id": f"backfill:r-community-jsonl:{payload_hash}",
        "external_id": external_id,
        "source_id": text(row.get("source_id")),
        "source_name": text(row.get("source_name")),
        "source_type": text(row.get("source_type")),
        "platform": text(row.get("platform")),
        "source_url": text(row.get("source_url")),
        "canonical_url": text(row.get("canonical_url")),
        "title": text(row.get("title")),
        "summary": text(row.get("summary")),
        "author": text(row.get("author")),
        "language": text(row.get("language")),
        "tags_json": json.dumps(row.get("tags") if isinstance(row.get("tags"), list) else [], ensure_ascii=False, separators=(",", ":")),
        "raw_json": json.dumps(row.get("raw") if isinstance(row.get("raw"), dict) else {}, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        "published_at": datetime_text(row.get("published_at")),
        "collected_at": collected_at,
        "collection_status": "collected",
        "payload_hash": payload_hash,
        "payload_json": payload_json,
        "active": 1,
        "ingested_at": now_text,
    }


def load_existing_keys(env: dict[str, str], rows: list[dict[str, Any]]) -> tuple[set[str], set[str]]:
    external_ids = sorted({text(row.get("external_id")) for row in rows if text(row.get("external_id"))})
    event_ids = sorted({text(row.get("event_id")) for row in rows if text(row.get("event_id"))})
    if not external_ids and not event_ids:
        return set(), set()
    existing_external: set[str] = set()
    existing_events: set[str] = set()
    max_chunks = max((len(external_ids) + 199) // 200, (len(event_ids) + 199) // 200)
    for index in range(max_chunks):
        external_chunk = external_ids[index * 200 : index * 200 + 200]
        event_chunk = event_ids[index * 200 : index * 200 + 200]
        where_parts: list[str] = []
        if external_chunk:
            where_parts.append(f"external_id IN ({clickhouse_string_list(external_chunk)})")
        if event_chunk:
            where_parts.append(f"event_id IN ({clickhouse_string_list(event_chunk)})")
        query = f"""
SELECT external_id, event_id
  FROM {TARGET_TABLE}
 WHERE {" OR ".join(where_parts)}
 FORMAT JSONEachRow
"""
        for row in query_rows(env, query):
            existing = text(row.get("external_id"))
            if existing:
                existing_external.add(existing)
            event_id = text(row.get("event_id"))
            if event_id:
                existing_events.add(event_id)
    return existing_external, existing_events


def query_rows(env: dict[str, str], query: str) -> list[dict[str, Any]]:
    user, password = clickhouse_auth(env)
    request = urllib.request.Request(clickhouse_url(env, max_execution_time="60"), data=query.encode("utf-8"), method="POST")
    request.add_header("Authorization", "Basic " + base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii"))
    request.add_header("Content-Type", "text/plain; charset=utf-8")
    try:
        with urllib.request.urlopen(request, timeout=75) as response:
            body = response.read().decode("utf-8")
    except urllib.error.URLError as exc:
        raise SystemExit(f"ClickHouse query failed: {exc.__class__.__name__}") from exc
    rows: list[dict[str, Any]] = []
    for line in body.splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def insert_rows(env: dict[str, str], rows: list[dict[str, Any]]) -> None:
    user, password = clickhouse_auth(env)
    body = f"INSERT INTO {TARGET_TABLE} SETTINGS insert_distributed_sync = 1 FORMAT JSONEachRow\n"
    body += "\n".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in rows)
    body += "\n"
    request = urllib.request.Request(clickhouse_url(env, max_execution_time="120"), data=body.encode("utf-8"), method="POST")
    request.add_header("Authorization", "Basic " + base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii"))
    request.add_header("Content-Type", "text/plain; charset=utf-8")
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            response.read()
    except urllib.error.URLError as exc:
        raise SystemExit(f"ClickHouse insert failed: {exc.__class__.__name__}") from exc


def clickhouse_url(env: dict[str, str], *, max_execution_time: str) -> str:
    return build_clickhouse_url(env, default_format="JSONEachRow", max_execution_time=max_execution_time, max_threads="2")


def clickhouse_auth(env: dict[str, str]) -> tuple[str, str]:
    user = env.get("CH_USER") or env.get("CLICKHOUSE_USER") or ""
    password = env.get("CH_PASSWORD") or env.get("CLICKHOUSE_PASSWORD") or ""
    if not user:
        raise SystemExit("ClickHouse user secret is required")
    return user, password


def load_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip().strip('"').strip("'")
    return {**env, **{key: value for key, value in os.environ.items() if value}}


def datetime_text(value: Any) -> str | None:
    raw = text(value)
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return raw
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=KST)
    return parsed.astimezone(KST).strftime("%Y-%m-%d %H:%M:%S.%f")[:23]


def now_kst_text() -> str:
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S.%f")[:23]


def clickhouse_string_list(values: list[str]) -> str:
    return ",".join("'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'" for value in values)


def chunks(values: list[str], size: int) -> list[list[str]]:
    return [values[index : index + size] for index in range(0, len(values), size)]


def text(value: Any) -> str:
    return "" if value is None else str(value).strip()


if __name__ == "__main__":
    sys.exit(main())
