#!/usr/bin/env python3
"""Collect and verify one owner-only HDD batch of Web-R Community source data."""

from __future__ import annotations

import argparse
from datetime import datetime
import fcntl
import hashlib
import json
import logging
import os
import re
import stat
import subprocess
import tempfile
from pathlib import Path

import yaml

from collect_r_sources import KST, RSourceCollector, write_capture_file
from validate_r_community_collection import DEFAULT_REQUIRED_SOURCE_IDS, merge_required_sources


SOURCE_TYPES = {"community_forum", "qna_feed", "social_tag", "fediverse_group", "organization_social", "workshop_event"}
RECEIPT_TYPES = {
    "webr.rss_capture.v1": ("rss_capture_id", "rss_payload_sha256", ".xml"),
    "webr.reddit_listing_capture.v1": ("listing_capture_id", "listing_payload_sha256", ".html"),
}
SCHEMA = "webr.community.capture_checkpoint.v1"


def assert_private(path: Path, expected_kind: int) -> None:
    info = path.lstat()
    if stat.S_IFMT(info.st_mode) != expected_kind or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ValueError(f"expected owner-only capture storage at {path.name}")


def check_hdd(root: Path) -> None:
    assert_private(root, stat.S_IFDIR)
    if root.resolve() != root.absolute():
        raise ValueError("source archive path must not traverse a symlink")
    device = subprocess.check_output(["findmnt", "-n", "-T", str(root), "-o", "SOURCE"], text=True).strip()
    if not device.startswith("/dev/") or "[" in device:
        raise ValueError("source archive has no directly identifiable block device")
    rotational = subprocess.check_output(["lsblk", "-dn", "-o", "ROTA", "--", device], text=True).strip()
    if rotational != "1":
        raise ValueError("source archive must be on a verified rotational device")


def scoped_config(config: dict, required: frozenset[str]) -> dict:
    sources = [
        source for source in config["sources"]
        if source.get("enabled", True) and source.get("source_type") in SOURCE_TYPES
        and (source["type"] == "rss" or (source["type"] == "reddit_subreddit" and source.get("public_listing_origin")))
    ]
    # Use the configured public feed for account sources so every item carries
    # the same exact-response receipt already used by the replay verifier.
    for source in config["sources"]:
        if (source.get("enabled", True) and source.get("source_type") in SOURCE_TYPES
                and source["type"] == "mastodon_account"
                and source.get("url", "").startswith("https://") and source["url"].endswith(".rss")):
            sources.append({**source, "public_api_fallback": False})
    ids = {source["id"] for source in sources}
    if not required.issubset(ids) or len(ids) != len(sources):
        raise ValueError("public capture config must include each required source exactly once")
    return {**config, "sources": sources}


def required_sources() -> frozenset[str]:
    extra = os.environ.get("R_COMMUNITY_REQUIRED_SOURCE_IDS", "")
    return frozenset(merge_required_sources(DEFAULT_REQUIRED_SOURCE_IDS, extra, []))


def read_private(path: Path) -> bytes:
    assert_private(path, stat.S_IFREG)
    return path.read_bytes()


def digest(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def capture_receipts(batch: Path, expected_sources: set[str]) -> dict:
    capture = batch / "capture"
    receipts = {}
    objects = {}
    if not capture.exists():
        return receipts
    for directory in (capture, capture / "inbound", capture / "l0"):
        assert_private(directory, stat.S_IFDIR)
    for path in sorted((capture / "inbound").glob("*.json")):
        body = read_private(path)
        receipt = json.loads(body)
        id_key, hash_key, suffix = RECEIPT_TYPES[receipt["schema"]]
        sha = receipt[hash_key]
        source = receipt["source_id"]
        if receipt["status"] != 200 or receipt[id_key] != path.stem or source not in expected_sources:
            raise ValueError("source receipt identity or HTTP status mismatch")
        if not re.fullmatch("[0-9a-f]{64}", sha):
            raise ValueError("invalid original-body hash")
        object_path = f"l0/{sha}{suffix}"
        if receipt["object_path"] != object_path:
            raise ValueError("source receipt points outside its original-body identity")
        if object_path not in objects:
            payload = read_private(capture / object_path)
            if digest(payload) != sha:
                raise ValueError("original response hash mismatch")
            objects[object_path] = len(payload)
        receipts[path.stem] = {
            "receipt_sha256": digest(body),
            "payload_sha256": sha,
            "source_id": source,
            "payload_bytes": objects[object_path],
        }
    return receipts


def batch_checkpoint(batch: Path, required: frozenset[str]) -> dict:
    assert_private(batch, stat.S_IFDIR)
    config = read_private(batch / "capture_config.yaml")
    expected = {source["id"] for source in yaml.safe_load(config)["sources"]}
    if not required.issubset(expected):
        raise ValueError("capture lacks a required source in its saved config")
    assert_private(batch / "normalized", stat.S_IFDIR)
    output = read_private(batch / "normalized" / "latest.jsonl")
    summary = read_private(batch / "normalized" / "latest_report.json")
    report = json.loads(summary)
    receipts = capture_receipts(batch, expected)
    received = {receipt["source_id"] for receipt in receipts.values()}
    identities = set()
    for line in output.splitlines():
        row = json.loads(line)
        raw = row["raw"]
        receipt_id = raw.get("rss_capture_id") or raw.get("listing_capture_id")
        sha = raw.get("rss_payload_sha256") or raw.get("listing_payload_sha256")
        receipt = receipts[receipt_id]
        identity = row["external_id"]
        if not identity or identity in identities or row["source_id"] != receipt["source_id"] or sha != receipt["payload_sha256"]:
            raise ValueError("normalized item does not identify exactly one captured original")
        identities.add(identity)
    if len(identities) != report["item_count"]:
        raise ValueError("normalized item count differs from the collection report")
    failed = {entry["source_id"] for entry in report["errors"]}
    return {
        "schema": SCHEMA,
        "collection_started_at": report["started_at"],
        "collection_finished_at": report["finished_at"],
        "configured_source_count": len(expected),
        "capture_config_sha256": digest(config),
        "normalized_rows": len(identities),
        "normalized_jsonl_sha256": digest(output),
        "collection_report_sha256": digest(summary),
        "required_sources": sorted(required),
        "required_received": sorted(required & received),
        "required_rows": {source: report["source_counts"].get(source, 0) for source in sorted(required)},
        "unreceived_sources": sorted(expected - received),
        "failed_sources": sorted(failed),
        "capture_receipts": receipts,
    }


def capture_batch(root: Path, config_path: Path, since_days: int, delay: float) -> Path:
    check_hdd(root)
    required = required_sources()
    config = scoped_config(yaml.safe_load(config_path.read_bytes()), required)
    revision = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=Path(__file__).resolve().parent, text=True
    ).strip()
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("capture source has no immutable Git revision")
    batch = Path(tempfile.mkdtemp(prefix="community-", dir=root))
    write_capture_file(batch / "capture_config.yaml", yaml.safe_dump(config, sort_keys=True).encode())
    window = None if since_days < 0 else since_days
    collector = RSourceCollector(config, window, delay, rss_capture_dir=batch / "capture")
    collector.session.trust_env = False
    try:
        collector.run()
    finally:
        collector.session.close()
    collector.write_outputs(batch / "normalized")
    for path in [*sorted(batch.rglob("*"), key=lambda child: len(child.parts), reverse=True), batch, root]:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    checkpoint = batch_checkpoint(batch, required)
    checkpoint["source_code_commit"] = revision
    write_capture_file(batch / "checkpoint.json", (json.dumps(checkpoint, sort_keys=True) + "\n").encode())
    return batch


def verify_batch(batch: Path) -> dict:
    assert_private(batch, stat.S_IFDIR)
    body = read_private(batch / "checkpoint.json")
    saved = json.loads(body)
    revision = saved.pop("source_code_commit")
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("checkpoint has no immutable source revision")
    required = frozenset(saved.get("required_sources", DEFAULT_REQUIRED_SOURCE_IDS))
    checked = batch_checkpoint(batch, required)
    if "required_sources" not in saved:
        # The first HDD checkpoint recorded these fields only in the collection report.
        saved["required_sources"] = checked["required_sources"]
        saved["failed_sources"] = checked["failed_sources"]
    if checked != saved:
        raise ValueError("checkpoint differs from the retained source inputs or normalized output")
    unavailable = set(checked["unreceived_sources"]) | set(checked["failed_sources"])
    return {
        "batch": batch.name,
        "checkpoint_sha256": digest(body),
        "source_code_commit": revision,
        "configured_sources": checked["configured_source_count"],
        "source_receipts": len(checked["capture_receipts"]),
        "normalized_items": checked["normalized_rows"],
        "required_rows": checked["required_rows"],
        "required_incomplete": sorted(unavailable & required),
        "unreceived_sources": checked["unreceived_sources"],
        "failed_sources": checked["failed_sources"],
    }


def capture_daily(root: Path, config_path: Path, since_days: int, delay: float) -> dict:
    check_hdd(root)
    lock = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        day = root / datetime.now(KST).date().isoformat()
        day.mkdir(mode=0o700, exist_ok=True)
        assert_private(day, stat.S_IFDIR)
        os.fsync(lock)
        marker = day / "completed.json"
        try:
            completed = json.loads(read_private(marker))
        except FileNotFoundError:
            pass
        else:
            name = completed["batch"]
            if not re.fullmatch(r"community-[a-z0-9_]{8}", name):
                raise ValueError("daily marker has an invalid batch identity")
            proof = verify_batch(day / name)
            if proof["required_incomplete"] or proof["checkpoint_sha256"] != completed["checkpoint_sha256"]:
                raise ValueError("daily marker does not identify a complete verified capture")
            return {**proof, "day": day.name, "reused": True}

        # A completed capture can survive interruption before the daily marker was written.
        for batch in sorted(day.glob("community-*")):
            if (batch / "checkpoint.json").exists():
                proof = verify_batch(batch)
                if not proof["required_incomplete"]:
                    break
        else:
            proof = verify_batch(capture_batch(day, config_path, since_days, delay))

        if not proof["required_incomplete"]:
            completed = {"batch": proof["batch"], "checkpoint_sha256": proof["checkpoint_sha256"]}
            write_capture_file(marker, (json.dumps(completed, sort_keys=True) + "\n").encode())
        return {**proof, "day": day.name, "reused": False}
    finally:
        os.close(lock)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--root", type=Path, help="Existing owner-only rotational archive directory")
    source.add_argument("--verify", type=Path, help="Previously captured batch directory")
    source.add_argument("--daily-root", type=Path, help="Owner-only HDD archive of one verified capture per KST day")
    parser.add_argument("--config", type=Path, default=Path("config/r_sources.yaml"))
    parser.add_argument("--since-days", type=int, default=7)
    parser.add_argument("--request-delay", type=float, default=0.5)
    args = parser.parse_args()
    os.umask(0o077)
    logging.basicConfig(level=logging.WARNING)
    try:
        if args.daily_root:
            proof = capture_daily(args.daily_root, args.config, args.since_days, args.request_delay)
        else:
            batch = args.verify or capture_batch(args.root, args.config, args.since_days, args.request_delay)
            proof = verify_batch(batch)
    except (KeyError, OSError, TypeError, ValueError, subprocess.CalledProcessError) as exc:
        logging.error("Community source checkpoint failed: %s", exc)
        return 2
    print(json.dumps(proof, sort_keys=True))
    return int(bool(proof["required_incomplete"]))


if __name__ == "__main__":
    raise SystemExit(main())
