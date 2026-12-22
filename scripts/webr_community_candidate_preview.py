#!/usr/bin/env python3
"""Capture a private dry-run export input from the existing four-replica loader."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory

from export_community_cdn import (CANDIDATE_PREVIEW_SCHEMA, GENERATION_ROW_FIELDS, candidate_projection_json_bytes,
                                 go_canonical_json_bytes, load_candidate_json, normalize_generation,
                                 verify_candidate_preview)
from owned_publication import private_path


SNAPSHOT_ALIASES = {"published_at": "created_at", "deduped_item_count": "cnt_read"}
NUMERIC_FIELDS = {"deduped_item_count", "withdrawal_revision", "account_authority_revision", "category_authority_revision"}
MAX_ROWS_BYTES = 64 * 1024 * 1024


def public_rows(snapshot):
    rows = []
    for row in snapshot:
        if int(row["is_secret"]) != 0:
            raise ValueError("candidate snapshot contains a private row")
        if (int(row["tombstone"]) != 0 or int(row["article_active"]) != 1 or int(row["user_blocked"]) != 0
                or int(row["user_active"]) != 1 or row["language_code"] != "ko"
                or row["category_url"] not in {"rcommunity", "notebook"}):
            continue
        public = {}
        for field in GENERATION_ROW_FIELDS:
            value = row[SNAPSHOT_ALIASES.get(field, field)]
            if field in NUMERIC_FIELDS:
                value = int(value)
                if not 0 <= value < 1 << 64:
                    raise ValueError("candidate has a public count or revision outside UInt64")
            elif field == "updated_at" and value is None:
                value = ""
            if field not in NUMERIC_FIELDS and not isinstance(value, str):
                raise ValueError("candidate has a non-string public field")
            if field in {"published_at", "updated_at"}:
                value = value[:19]
            public[field] = value
        rows.append(public)
    return sorted(rows, key=lambda item: item["uuid"])


def stage_preview(destination, candidate, breakdown, parent):
    if not destination.is_absolute() or destination.parent.resolve() != destination.parent:
        raise ValueError("candidate preview destination must use an absolute owner-private directory")
    private_path(destination.parent, directory=True)
    if destination.exists() or destination.is_symlink():
        raise ValueError("candidate preview destination already exists")
    rows = public_rows(candidate.rows)
    counts = breakdown["counts"]
    if len(rows) != counts["cdn_visible"] or len({row["uuid"] for row in rows}) != len(rows):
        raise ValueError("preview rows differ from the loader's visible CDN identities")
    generation = candidate.generation
    parent_sha = hashlib.sha256(go_canonical_json_bytes(parent)).hexdigest()
    receipt = {"schema": CANDIDATE_PREVIEW_SCHEMA, "candidate_loaded": False, "generation": generation,
               "previous_generation": candidate.previous_generation, "parent_sha256": parent_sha,
               "source_sha256": candidate.source_sha256, "row_count": len(candidate.rows),
               "visible_row_count": counts["visible"],
               "public_rows_sha256": hashlib.sha256(candidate_projection_json_bytes(rows)).hexdigest()}
    verify_candidate_preview(generation, parent, parent_sha, receipt, rows)
    with TemporaryDirectory(prefix=".community-preview-", dir=destination.parent) as temp:
        staged = Path(temp) / "preview"
        staged.mkdir(mode=0o700)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
        with os.fdopen(os.open(staged / "public-rows.jsonl", flags, 0o600), "wb") as stream:
            size = 0
            for row in rows:
                data = candidate_projection_json_bytes(row) + b"\n"
                size += len(data)
                if size > MAX_ROWS_BYTES:
                    raise ValueError("candidate preview exceeds the existing exporter row limit")
                stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        with os.fdopen(os.open(staged / "preview.json", flags, 0o600), "wb") as stream:
            stream.write(candidate_projection_json_bytes(receipt) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
        staged.rename(destination)
    return receipt


def checked_sql_source(root, commit):
    if root.resolve() != root or not re.fullmatch(r"[a-f0-9]{40}", commit):
        raise ValueError("candidate preview requires an exact SQL checkout")
    args = ["git", "-C", str(root)]
    if subprocess.check_output([*args, "rev-parse", "HEAD"], timeout=6).decode().strip() != commit:
        raise ValueError("candidate preview SQL commit differs")
    directory = "docker-compose/50005_Clickhouse_Statground"
    for module in ("webr_community_generation_loader.py", "webr_community_generation_publisher.py"):
        rel = directory + "/" + module
        path = root / rel
        body = subprocess.check_output([*args, "show", commit + ":" + rel], timeout=6)
        if path.resolve() != path or not path.is_file() or path.read_bytes() != body:
            raise ValueError("candidate preview SQL source differs from committed bytes")
    return root / directory


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sql-source", type=Path, required=True)
    parser.add_argument("--sql-commit", required=True)
    parser.add_argument("--clickhouse-client", type=Path, required=True)
    parser.add_argument("--endpoint", action="append", default=[])
    parser.add_argument("--generation", required=True)
    parser.add_argument("--locale-parent", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    sys.path.insert(0, str(checked_sql_source(args.sql_source, args.sql_commit)))
    from webr_community_generation_loader import Client, Loader, candidate_public_breakdown, parse_endpoints

    parent = load_candidate_json(args.locale_parent, 64 * 1024, owner_only=True)
    endpoints = parse_endpoints(args.endpoint)
    loader = Loader(Client(args.clickhouse_client, endpoints), endpoints)
    if loader.publisher.latest_state().authority() != parent:
        raise SystemExit("candidate preview parent changed before capture")
    candidate = loader.candidate(normalize_generation(args.generation))
    if loader.publisher.latest_state().authority() != parent:
        raise SystemExit("candidate preview parent changed during capture")
    receipt = stage_preview(args.output_dir, candidate, candidate_public_breakdown(candidate), parent)
    print(json.dumps(receipt, sort_keys=True))


if __name__ == "__main__":
    main()
