#!/usr/bin/env python3
"""Insert collected R Community JSONL rows directly into ClickHouse raw table."""

from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import io
import json
import os
import re
import sys
import tarfile
import tempfile
import urllib.error
import urllib.request
import uuid
from collections.abc import Iterable
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit
from zoneinfo import ZoneInfo

from clickhouse_http import build_clickhouse_url


KST = ZoneInfo("Asia/Seoul")
TARGET_TABLE = "Data_R_Community_Raw.r_community_item_raw"
REPLAY_MEMBER = re.compile(r"manifest\.json|l1/latest\.jsonl|inbound/[0-9a-f-]{36}\.json|l0/[0-9a-f]{64}\.(xml|html)")
MAX_REPLAY_BYTES = 16 * 1024 * 1024
MAX_REPLAY_FILES = 256
REPLAY_PRESSURE_TARGETS = (
    "replica:Data_R_Community_Raw.r_community_item_raw_local",
    "replica:Data_R_Community_Service.r_community_item_current_local",
    "replica:Data_R_Community_Service.r_community_item_read_current_local",
    "replica:Data_R_Community_Service.r_community_daily_digest_local",
    "local:Data_R_Community_Log.r_project_direct_insert_outbox",
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", default=".env", help="env file with ClickHouse credentials")
    parser.add_argument("--jsonl", default="data/collected/r/latest.jsonl", help="collector JSONL path")
    parser.add_argument("--dry-run", action="store_true", help="build rows but do not insert")
    parser.add_argument("--verify-rss-archive", type=Path, help="verify a local RSS recovery archive before DB reconciliation")
    parser.add_argument("--replay-bundle", type=Path, help="verify a sealed RSS and Reddit historical archive")
    parser.add_argument("--manifest-sha256", help="trusted digest of the sealed replay manifest")
    parser.add_argument("--prepare-replay", type=Path, help="seal a local replay bundle without accessing ClickHouse")
    parser.add_argument("--archive-batch", action="append", type=Path, default=[], help="source capture batch to use for replay; repeatable")
    parser.add_argument("--from-date", type=date.fromisoformat, help="first original publication date in Korea time")
    parser.add_argument("--through-date", type=date.fromisoformat, help="last original publication date in Korea time")
    replay = parser.add_mutually_exclusive_group()
    replay.add_argument("--reconcile-replay", action="store_true", help="compare a verified replay with ClickHouse without inserting")
    replay.add_argument("--apply-replay", action="store_true", help="reconcile and apply a verified replay through the existing writer")
    args = parser.parse_args()

    if args.replay_bundle is None and (args.manifest_sha256 or args.reconcile_replay or args.apply_replay):
        parser.error("replay options require --replay-bundle")
    if args.replay_bundle and (not args.manifest_sha256 or args.verify_rss_archive or (args.apply_replay and args.dry_run)):
        parser.error("--replay-bundle requires --manifest-sha256 and accepts one verification or write mode")

    if args.prepare_replay:
        if args.verify_rss_archive or args.replay_bundle or not (args.archive_batch and args.from_date and args.through_date):
            parser.error("--prepare-replay requires --archive-batch and both dates, with no other replay mode")
        try:
            proof = prepare_replay_bundle(args.prepare_replay, args.archive_batch, args.from_date, args.through_date)
        except (KeyError, OSError, TypeError, ValueError, tarfile.TarError) as exc:
            raise SystemExit(f"replay preparation failed: {exc}") from exc
        print(json.dumps(proof, sort_keys=True))
        return 0
    if args.archive_batch or args.from_date or args.through_date:
        parser.error("archive batch and date options require --prepare-replay")

    if args.verify_rss_archive is not None:
        try:
            proof = verify_rss_archive(args.verify_rss_archive)
        except (KeyError, OSError, TypeError, ValueError) as exc:
            raise SystemExit(f"RSS recovery archive verification failed: {exc}") from exc
        print(json.dumps(proof))
        return 0

    if args.replay_bundle is not None:
        try:
            rows, proof = verify_replay_bundle(args.replay_bundle, args.manifest_sha256)
        except (KeyError, OSError, TypeError, ValueError, tarfile.TarError) as exc:
            raise SystemExit(f"replay bundle verification failed: {exc}") from exc
        if not (args.reconcile_replay or args.apply_replay):
            print(json.dumps(proof))
            return 0
    else:
        rows = load_jsonl(Path(args.jsonl))
    env = load_env(Path(args.env))
    if args.apply_replay:
        verify_replay_write_pressure(env)
    candidates = [to_raw_row(row) for row in rows if text(row.get("external_id"))]
    existing_external, existing_events = load_existing_keys(env, candidates)
    prepared = [
        row
        for row in candidates
        if row["external_id"] not in existing_external and row["event_id"] not in existing_events
    ]
    if args.dry_run or args.reconcile_replay:
        existing_count = len(candidates) - len(prepared)
        print(json.dumps({"input_rows": len(rows), "existing": existing_count, "insertable": len(prepared)}, ensure_ascii=False))
        return 0
    if prepared:
        insert_rows(env, prepared)
        if args.apply_replay:
            stored_ids, stored_events = load_existing_keys(env, prepared)
            if {row["external_id"] for row in prepared} - stored_ids or {row["event_id"] for row in prepared} - stored_events:
                raise SystemExit("replay insert readback is incomplete; reconcile destination before retry")
    existing_count = len(candidates) - len(prepared)
    print(json.dumps({"input_rows": len(rows), "existing": existing_count, "inserted": len(prepared)}, ensure_ascii=False))
    return 0


def verify_replay_write_pressure(env: dict[str, str]) -> None:
    from clickhouse_pressure_gate import clickhouse_url as pressure_url
    from clickhouse_pressure_gate import evaluate, fetch_snapshot, load_thresholds

    gate_env = {
        **env,
        "CLICKHOUSE_DIRECT_ENDPOINT_HOSTNAME": "clickhouse-s1-r1",
        "CLICKHOUSE_PRESSURE_GATE_TARGETS": ",".join(REPLAY_PRESSURE_TARGETS),
    }
    try:
        writer = urlsplit(clickhouse_url(env, max_execution_time="10"))
        pressure = urlsplit(pressure_url(gate_env))
        if (writer.scheme, writer.netloc, writer.path.rstrip("/")) != (pressure.scheme, pressure.netloc, pressure.path.rstrip("/")):
            raise SystemExit("replay writer and pressure gate must use the same endpoint")
        reasons = evaluate(fetch_snapshot(gate_env), load_thresholds(gate_env))
    except (ValueError, RuntimeError) as exc:
        raise SystemExit("replay writer pressure gate could not verify the configured endpoint") from exc
    if reasons:
        raise SystemExit("replay writer pressure gate refused the exact target tables")


def read_replay_files(path: Path) -> dict[str, bytes]:
    files: dict[str, bytes] = {}
    total = 0
    with tarfile.open(path, "r|gz") as archive:
        for member in archive:
            if not member.isfile() or not REPLAY_MEMBER.fullmatch(member.name) or member.name in files:
                raise ValueError("unexpected or repeated replay member")
            total += member.size
            if total > MAX_REPLAY_BYTES or len(files) >= MAX_REPLAY_FILES or member.size <= 0:
                raise ValueError("replay archive exceeds its payload limit")
            handle = archive.extractfile(member)
            if handle is None:
                raise ValueError("replay archive member could not be read")
            with handle:
                files[member.name] = handle.read()
    return files


def prepare_replay_bundle(output: Path, batches: list[Path], first_day: date, last_day: date) -> dict[str, Any]:
    import stat

    from capture_webr_community import assert_private, read_private, verify_batch

    if last_day < first_day or not 1 <= len(batches) <= MAX_REPLAY_FILES:
        raise ValueError("invalid replay dates or number of source batches")
    assert_private(output.parent, stat.S_IFDIR)
    if output.exists() or output.is_symlink():
        raise FileExistsError(output)

    candidates: dict[str, tuple[tuple[datetime, str], Path, dict, dict]] = {}
    for batch in batches:
        proof = verify_batch(batch)
        if proof["required_incomplete"]:
            raise ValueError("source batch lacks a verified required feed")
        checkpoint_body = read_private(batch / "checkpoint.json")
        if hashlib.sha256(checkpoint_body).hexdigest() != proof["checkpoint_sha256"]:
            raise ValueError("source checkpoint changed after verification")
        checkpoint = json.loads(checkpoint_body)
        normalized = batch / "normalized/latest.jsonl"
        rows = read_private(normalized)
        if hashlib.sha256(rows).hexdigest() != checkpoint["normalized_jsonl_sha256"]:
            raise ValueError("normalized rows changed after verification")
        rank = (datetime.fromisoformat(checkpoint["collection_finished_at"]), proof["checkpoint_sha256"])
        for row in parse_jsonl(normalized, rows.decode("utf-8").splitlines()):
            identity = row["external_id"]
            if identity not in candidates or candidates[identity][0] < rank:
                candidates[identity] = (rank, batch, checkpoint, row)

    files: dict[str, bytes] = {}
    selected = []
    checkpoints: set[str] = set()
    for rank, batch, checkpoint, row in (candidates[key] for key in sorted(candidates)):
        if not row.get("published_at"):
            continue
        published = datetime.fromisoformat(row["published_at"].replace("Z", "+00:00"))
        if published.utcoffset() is None:
            raise ValueError("archived publication time lacks an offset")
        if not first_day <= published.astimezone(KST).date() <= last_day:
            continue
        raw = row["raw"]
        receipt_id = raw.get("rss_capture_id") or raw["listing_capture_id"]
        expected = checkpoint["capture_receipts"][receipt_id]
        receipt_name = f"inbound/{receipt_id}.json"
        receipt_body = files.get(receipt_name)
        if receipt_body is None:
            receipt_body = read_private(batch / "capture" / receipt_name)
            files[receipt_name] = receipt_body
        if hashlib.sha256(receipt_body).hexdigest() != expected["receipt_sha256"]:
            raise ValueError("archived receipt differs from its checkpoint")
        object_name = json.loads(receipt_body)["object_path"]
        if object_name not in files:
            files[object_name] = read_private(batch / "capture" / object_name)
        selected.append(row)
        checkpoints.add(rank[1])
    if not selected:
        raise ValueError("the selected archives contain no items in the requested publication dates")
    files["l1/latest.jsonl"] = b"".join(
        (json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n").encode() for row in selected
    )
    manifest = json.dumps({
        "schema": "webr.community.replay.v1",
        "period_kst": [first_day.isoformat(), last_day.isoformat()],
        "rows": len(selected),
        "archive_checkpoints": sorted(checkpoints),
        "files": {name: hashlib.sha256(body).hexdigest() for name, body in files.items()},
    }, sort_keys=True).encode()
    files["manifest.json"] = manifest
    if len(files) > MAX_REPLAY_FILES or sum(map(len, files.values())) > MAX_REPLAY_BYTES:
        raise ValueError("selected replay exceeds the existing bundle limit; use a smaller period")

    with tempfile.NamedTemporaryFile(dir=output.parent) as temporary:
        with (
            gzip.GzipFile(fileobj=temporary, mode="wb", filename="", mtime=0) as compressed,
            tarfile.open(fileobj=compressed, mode="w|") as archive,
        ):
            for name, body in sorted(files.items()):
                member = tarfile.TarInfo(name)
                member.size = len(body)
                member.mode = 0o600
                archive.addfile(member, io.BytesIO(body))
        temporary.flush()
        os.fsync(temporary.fileno())
        _, proof = verify_replay_bundle(Path(temporary.name), hashlib.sha256(manifest).hexdigest())
        os.link(temporary.name, output)
    directory = os.open(output.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return {
        **proof,
        "archive_checkpoints": len(checkpoints),
        "unobserved_dates": (last_day - first_day).days + 1 - proof["covered_dates"],
    }


def verify_replay_bundle(path: Path, expected_sha256: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    import feedparser

    from collect_r_sources import canonicalize_url, compact_text, make_external_id, parse_reddit_public_listing

    files = read_replay_files(path)
    manifest_body = files.pop("manifest.json")
    if hashlib.sha256(manifest_body).hexdigest() != expected_sha256:
        raise ValueError("replay manifest hash mismatch")
    manifest = json.loads(manifest_body)
    if manifest.get("schema") != "webr.community.replay.v1":
        raise ValueError("unexpected replay schema")
    if set(manifest["files"]) != set(files) or any(
        hashlib.sha256(body).hexdigest() != manifest["files"][name] for name, body in files.items()
    ):
        raise ValueError("replay archive member hash or inventory mismatch")
    first_day, last_day = (date.fromisoformat(value) for value in manifest["period_kst"])
    if last_day < first_day:
        raise ValueError("invalid replay date range")
    rows = parse_jsonl(path, files["l1/latest.jsonl"].decode("utf-8").splitlines())
    if not rows or len(rows) != manifest["rows"]:
        raise ValueError("replay row count differs from manifest")

    receipts = {}
    for name, body in files.items():
        if not name.startswith("inbound/"):
            continue
        receipt = json.loads(body)
        capture_id = Path(name).stem
        kind = receipt["schema"]
        if kind not in {"webr.rss_capture.v1", "webr.reddit_listing_capture.v1"} or receipt["status"] != 200:
            raise ValueError("invalid replay source receipt kind or status")
        rss = kind == "webr.rss_capture.v1"
        id_key = "rss_capture_id" if rss else "listing_capture_id"
        hash_key = "rss_payload_sha256" if rss else "listing_payload_sha256"
        digest = receipt[hash_key]
        object_path = "l0/" + digest + (".xml" if rss else ".html")
        if not re.fullmatch(r"[0-9a-f]{64}", digest) or receipt[id_key] != capture_id or receipt["object_path"] != object_path:
            raise ValueError("invalid replay source receipt identity")
        source = files[object_path]
        if hashlib.sha256(source).hexdigest() != digest:
            raise ValueError("replay source response hash mismatch")
        if rss:
            entries = rss_entry_keys(feedparser.parse(source).entries, receipt["url"])
        else:
            subreddit = receipt["source_id"].removeprefix("reddit:r/")
            if subreddit == receipt["source_id"]:
                raise ValueError("invalid Reddit source identity")
            posts, _ = parse_reddit_public_listing(source, subreddit)
            entries = {
                ("t3_" + native, link, compact_text(title)[:500], when.astimezone(KST).isoformat(timespec="seconds"))
                for native, link, title, when in posts
            }
        receipts[capture_id] = (receipt, entries)

    external_ids: set[str] = set()
    dates: set[date] = set()
    for row in rows:
        raw = row["raw"]
        rss = raw["collector"] == "rss"
        if not rss and raw["collector"] != "reddit_public_html":
            raise ValueError("unexpected replay row collector")
        id_key = "rss_capture_id" if rss else "listing_capture_id"
        hash_key = "rss_payload_sha256" if rss else "listing_payload_sha256"
        native = raw["entry_id"] if rss else raw["name"]
        link = raw["link"] if rss else raw["permalink"]
        receipt, entries = receipts[raw[id_key]]
        published_at = datetime.fromisoformat(row["published_at"].replace("Z", "+00:00"))
        if published_at.utcoffset() is None:
            raise ValueError("replay row lacks a publication offset")
        published_at = published_at.astimezone(KST)
        canonical_link = link if rss else urljoin("https://www.reddit.com", link)
        external_id = row["external_id"]
        if (
            row["source_id"] != receipt["source_id"] or receipt[hash_key] != raw[hash_key]
            or receipt["url"] != raw["feed_url" if rss else "listing_url"]
            or (native, link, row["title"], published_at.isoformat(timespec="seconds")) not in entries
            or external_id != make_external_id(receipt["source_id"], native)
            or row["canonical_url"] != canonicalize_url(canonical_link)
            or external_id in external_ids
            or not first_day <= published_at.date() <= last_day
        ):
            raise ValueError("replay row differs from source, range or identity")
        external_ids.add(external_id)
        dates.add(published_at.date())
    return rows, {
        "state": "verified_replay_bundle",
        "manifest_sha256": expected_sha256,
        "period_kst": [first_day.isoformat(), last_day.isoformat()],
        "input_rows": len(rows),
        "capture_count": len(receipts),
        "covered_dates": len(dates),
    }


def rss_entry_keys(entries: Iterable[Any], url: str) -> set[tuple[str, str, str, str]]:
    from collect_r_sources import compact_text, entry_datetime, html_to_text

    result = set()
    for entry in entries:
        link = entry.get("link") or entry.get("id") or url
        native_id = entry.get("id") or entry.get("guid") or link
        title = compact_text(html_to_text(entry.get("title") or link))[:500]
        published_at = entry_datetime(entry)
        if published_at:
            result.add((native_id, link, title, published_at))
    return result


def verify_rss_archive(root: Path) -> dict[str, Any]:
    import feedparser

    from collect_r_sources import canonicalize_url, make_external_id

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
        feed_entries[capture_id] = rss_entry_keys(objects[receipt["rss_payload_sha256"]], receipt["url"])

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
