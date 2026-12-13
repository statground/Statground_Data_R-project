"""Register one approved editorial article and external Workshop for the native publisher."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
import hashlib
from html import escape
import json
import os
from pathlib import Path
import time
import uuid
from zoneinfo import ZoneInfo

from backfill_r_community_jsonl_to_clickhouse import to_raw_row
from wait_r_community_ingestion import clickhouse_request, query_json_each_row


EDITORIAL_TAG = "refs/tags/webr-community-publish-bnlearn-user2027-20261213-once"
EDITORIAL_PARENT = "326c9c8d8c51cc42fe2e3eef9e9f18a32014e591a9b429821377c0caa05a68f6"
EDITORIAL_DATE = date(2026, 12, 13)
SELECTION = Path(__file__).resolve().parents[1] / "config" / "webr_community_editorial_20261213.json"
SELECTION_SHA256 = "fce2357117a760485cccf0574d4ed2e03c9378aa75e5844a42c575a2dc7f1f1f"
WORKSHOP_SOURCE = "editorial:webr:user2027-latinr"
WORKSHOP_EXTERNAL_ID = "r-project-conference:rconf-user-2027"
ARTICLE_SOURCE = "editorial:webr:bnlearn-5.3"
DIGEST_TABLE = "Data_R_Community_Service.r_community_daily_digest"
RAW_TABLE = "Data_R_Community_Raw.r_community_item_raw"
KST = ZoneInfo("Asia/Seoul")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical_json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def approved_selection():
    raw = SELECTION.read_bytes()
    if digest(raw) != SELECTION_SHA256:
        raise ValueError("editorial selection differs from the approved bytes")
    selection = json.loads(raw)
    if selection["schema"] != "webr.community.editorial-selection.v1":
        raise ValueError("unexpected editorial selection schema")
    return selection


def workshop_schedule(workshop):
    zone = ZoneInfo(workshop["timezone"])
    start = date.fromisoformat(workshop["starts_on"])
    stop = date.fromisoformat(workshop["ends_on"]) + timedelta(days=1)
    if start >= stop:
        raise ValueError("invalid workshop dates")
    start_at = datetime.combine(start, datetime.min.time(), zone).astimezone(KST)
    ends_at = (datetime.combine(stop, datetime.min.time(), zone) - timedelta(seconds=1)).astimezone(KST)
    return start_at.strftime("%Y-%m-%d %H:%M:%S"), ends_at.strftime("%Y-%m-%d %H:%M:%S")


def prepared_rows(selection):
    timestamp = datetime.fromisoformat(selection["prepared_at"]).astimezone(KST)
    if timestamp.date() != EDITORIAL_DATE:
        raise ValueError("editorial selection has an unexpected preparation date")
    article, workshop = selection["article"], selection["workshop"]
    display_date = timestamp.strftime("%Y-%m-%d %H:%M:%S")
    digest_id = "sha256:" + digest(f"{timestamp.date()}|editorial|{ARTICLE_SOURCE}|Web-R|Web-R".encode())
    article_row = {
        "digest_id": digest_id,
        "digest_uuid": str(uuid.UUID(hex=digest(digest_id.encode())[:32])),
        "digest_date": timestamp.date().isoformat(),
        "source_type": "editorial",
        "source_id": ARTICLE_SOURCE,
        "source_name": "Web-R",
        "platform": "Web-R",
        "source_url": article["source_links"][0]["canonical_url"],
        "title": article["title"],
        "summary": "<p>" + escape(article["body"]) + "</p>",
        "item_count": len(article["source_links"]),
        "deduped_item_count": len(article["source_links"]),
        "source_items_json": canonical_json(article["source_links"]),
        "model": "",
        "prompt_hash": "",
        "generation_status": "generated",
        "created_at": display_date,
        "updated_at": display_date,
        "active": 1,
        "version": int(timestamp.timestamp() * 1000),
    }
    article_row["payload_hash"] = digest(canonical_json(article_row).encode())
    starts_at, ends_at = workshop_schedule(workshop)
    workshop_row = to_raw_row({
        "external_id": WORKSHOP_EXTERNAL_ID,
        "source_id": WORKSHOP_SOURCE,
        "source_name": "useR! 2027 · LatinR",
        "source_type": "workshop_event",
        "platform": "r-project",
        "source_url": workshop["canonical_url"],
        "canonical_url": workshop["canonical_url"],
        "title": workshop["title"],
        "summary": workshop["summary"],
        "language": "ko",
        "tags": ["R", "useR", "LatinR", "conference"],
        "collected_at": timestamp.isoformat(),
        "raw": {"starts_at": starts_at, "ends_at": ends_at, "venue": workshop["venue"],
                "selection_sha256": SELECTION_SHA256},
    })
    workshop_row["ingested_at"] = display_date
    return article_row, workshop_row


def sql_string(value):
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def registered_article(row):
    matches = query_json_each_row(f"""
        SELECT DISTINCT digest_id, payload_hash, toUInt8(active) AS active
        FROM {DIGEST_TABLE}
        WHERE digest_id = {sql_string(row["digest_id"])}
           OR (positionCaseInsensitiveUTF8(title, 'bnlearn') > 0 AND position(title, '5.3') > 0)
           OR (positionCaseInsensitiveUTF8(summary, 'bnlearn') > 0 AND position(summary, '5.3') > 0)
        LIMIT 2 FORMAT JSONEachRow
        """, 30)
    expected = {"digest_id": row["digest_id"], "payload_hash": row["payload_hash"], "active": 1}
    if matches and matches != [expected]:
        raise ValueError("an existing bnlearn 5.3 digest needs owner reconciliation")
    return bool(matches)


def registered_workshop(row):
    matches = query_json_each_row(f"""
        SELECT DISTINCT external_id, payload_hash, toUInt8(active) AS active
        FROM {RAW_TABLE}
        WHERE external_id = {sql_string(row["external_id"])}
           OR replaceRegexpOne(canonical_url, '/+$', '') = 'https://user2027.r-project.org'
           OR (positionCaseInsensitiveUTF8(title, 'useR') > 0 AND position(title, '2027') > 0)
        LIMIT 2 FORMAT JSONEachRow
        """, 30)
    expected = {"external_id": row["external_id"], "payload_hash": row["payload_hash"], "active": 1}
    if matches and matches != [expected]:
        raise ValueError("an existing useR! 2027 source needs owner reconciliation")
    return bool(matches)


def insert_row(table, row):
    token = sql_string(row["payload_hash"])
    clickhouse_request(
        f"INSERT INTO {table} SETTINGS insert_distributed_sync = 1, insert_deduplication_token = {token} "
        f"FORMAT JSONEachRow\n{canonical_json(row)}\n", 40,
    )


def identity_is_approved():
    return all(os.environ.get(key) == value for key, value in {
        "GITHUB_REPOSITORY": "statground/Statground_Data_R-project",
        "GITHUB_EVENT_NAME": "push", "GITHUB_ACTOR": "statground",
        "GITHUB_REF": EDITORIAL_TAG, "GITHUB_RUN_ATTEMPT": "1",
    }.items())


def verify_workshop_source():
    rows = query_json_each_row(f"""
        SELECT external_id, source_id, canonical_url
        FROM Data_R_Community_Service.v_r_community_latest_dedup
        WHERE external_id = '{WORKSHOP_EXTERNAL_ID}'
        LIMIT 2 FORMAT JSONEachRow
        """, 20)
    return rows == [{"external_id": WORKSHOP_EXTERNAL_ID, "source_id": WORKSHOP_SOURCE,
                     "canonical_url": approved_selection()["workshop"]["canonical_url"]}]


def register(article, workshop):
    if not identity_is_approved():
        raise ValueError("registration requires the approved protected workflow invocation")
    article_exists = registered_article(article)
    workshop_exists = registered_workshop(workshop)
    if not workshop_exists:
        insert_row(RAW_TABLE, workshop)
    if not article_exists:
        insert_row(DIGEST_TABLE, article)
    for attempt in range(8):
        if registered_article(article) and registered_workshop(workshop) and verify_workshop_source():
            return
        if attempt < 7:
            time.sleep(5)
    raise ValueError("both exact editorial source rows were not confirmed")


def verify_candidate(path, article):
    with path.open(encoding="utf-8") as input_file:
        matching = [row for line in input_file if (row := json.loads(line))["uuid"] == article["digest_uuid"]]
    if len(matching) != 1 or any(matching[0][key] != article[expected] for key, expected in (
        ("source_id", "source_id"), ("title", "title"), ("content", "summary"),
    )):
        raise ValueError("the exact article is missing from the native publication candidate")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--verify-candidate", type=Path)
    args = parser.parse_args()
    try:
        article, workshop = prepared_rows(approved_selection())
        if args.apply:
            register(article, workshop)
        if args.verify_candidate:
            verify_candidate(args.verify_candidate, article)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"{error}\n")
    print(canonical_json({"article_uuid": article["digest_uuid"], "workshop_external_id": workshop["external_id"],
                          "applied": args.apply, "candidate_verified": bool(args.verify_candidate)}))


if __name__ == "__main__":
    main()
