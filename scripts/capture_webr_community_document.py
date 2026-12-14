"""Capture or verify one reviewed public Community source document on private HDD."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import stat
import sys
from urllib.parse import urlsplit
from uuid import uuid4

import requests

from capture_webr_community import assert_private, check_hdd, digest, read_private
from collect_r_sources import write_capture_file


SCHEMA = "webr.community.document_capture.v1"
MAX_BYTES = 8 * 1024 * 1024
MEDIA = {"text/html": ".html", "application/xhtml+xml": ".html", "application/json": ".json",
         "application/xml": ".xml", "text/xml": ".xml", "application/pdf": ".pdf"}


def approved_url(url):
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
            or parsed.port not in (None, 443) or parsed.query or parsed.fragment):
        raise ValueError("use an explicit public HTTPS document URL without query or fragment")


def verify(root, capture_id):
    check_hdd(root)
    for name in ("inbound", "l0"):
        assert_private(root / name, stat.S_IFDIR)
    if not re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", capture_id):
        raise ValueError("invalid document capture ID")
    receipt = json.loads(read_private(root / "inbound" / f"{capture_id}.json"))
    approved_url(receipt["url"])
    sha = receipt["payload_sha256"]
    object_path = f"l0/{sha}{MEDIA[receipt['content_type']]}"
    if (receipt["schema"] != SCHEMA or receipt["capture_id"] != capture_id or receipt["status"] != 200
            or not re.fullmatch(r"[a-f0-9]{64}", sha) or receipt["object_path"] != object_path):
        raise ValueError("document receipt identity mismatch")
    payload = read_private(root / object_path)
    if not payload or len(payload) != receipt["payload_bytes"] or digest(payload) != sha:
        raise ValueError("original document bytes do not match the receipt")
    return {key: receipt[key] for key in ("capture_id", "payload_sha256", "source_item_id", "observed_at", "capture_class", "url")}


def capture(root, url, source_item_id, capture_class, expected_sha256=None):
    check_hdd(root)
    approved_url(url)
    if not source_item_id.strip():
        raise ValueError("the owner must supply the stable source item identity")
    if expected_sha256 is not None and not re.fullmatch(r"[a-f0-9]{64}", expected_sha256):
        raise ValueError("expected a SHA-256 digest of the approved source bytes")
    with requests.Session() as session:
        session.trust_env = False
        with session.get(url, stream=True, allow_redirects=False, timeout=(8, 15)) as response:
            media = response.headers.get("Content-Type", "").split(";", 1)[0].lower().strip()
            if response.status_code != 200 or media not in MEDIA:
                raise ValueError("expected a public document with an approved media type and HTTP 200")
            body = bytearray()
            for chunk in response.iter_content(65536):
                body.extend(chunk)
                if len(body) > MAX_BYTES:
                    raise ValueError("document exceeds the capture limit")
    if not body:
        raise ValueError("empty source document")
    sha = digest(body)
    if media == "application/pdf" and not body.startswith(b"%PDF-"):
        raise ValueError("document bytes do not have a PDF header")
    if expected_sha256 is not None and sha != expected_sha256:
        raise ValueError("source bytes differ from the approved SHA-256")
    for name in ("inbound", "l0"):
        directory = root / name
        directory.mkdir(mode=0o700, exist_ok=True)
        assert_private(directory, stat.S_IFDIR)
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    capture_id = str(uuid4())
    object_path = f"l0/{sha}{MEDIA[media]}"
    receipt = {"schema": SCHEMA, "capture_id": capture_id, "payload_sha256": sha,
               "source_item_id": source_item_id, "url": url, "capture_class": capture_class,
               "observed_at": datetime.now(timezone.utc).isoformat(), "status": 200, "content_type": media,
               "object_path": object_path, "payload_bytes": len(body)}
    write_capture_file(root / object_path, bytes(body))
    write_capture_file(root / "inbound" / f"{capture_id}.json", (json.dumps(receipt, sort_keys=True) + "\n").encode())
    return verify(root, capture_id)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path, help="Existing owner-only HDD directory")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--url")
    action.add_argument("--verify")
    parser.add_argument("--source-item-id")
    parser.add_argument("--capture-class", choices=("original", "recovered"))
    parser.add_argument("--expected-sha256")
    args = parser.parse_args()
    try:
        if args.verify:
            result = verify(args.root, args.verify)
        else:
            if not args.source_item_id or not args.capture_class:
                raise ValueError("capture requires source item ID and capture class")
            result = capture(args.root, args.url, args.source_item_id, args.capture_class, args.expected_sha256)
    except (KeyError, OSError, ValueError, requests.RequestException) as exc:
        parser.exit(1, f"document capture failed: {exc}\n")
    json.dump(result, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
