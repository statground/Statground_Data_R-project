#!/usr/bin/python3 -I
"""Apply a signed server-prepared Notebook to the existing testgo reader only."""

import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import NAMESPACE_URL, uuid5

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey


CONFIG = Path("/etc/webr-owned-notebook-testgo.json")
ORIGIN = "https://testgo.web-r.org"
TARGET = Path("/home/.webr-testgo-hdd/operations/notebook-native-overlay-retirement-20261213/catalog.json")
SCHEMA = "webr.test-editorial-catalog.v1"
STAGE = "webr.owned-notebook-testgo-stage.v1"
RETIRE = "webr.owned-notebook-testgo-retire.v1"
STAGE_LOCALES = "webr.owned-notebook-testgo-stage-locales.v1"
RETIRE_LOCALES = "webr.owned-notebook-testgo-retire-locales.v1"
LOCALE_BASE = "original_notebook_sha256"
PREVIOUS_LOCALES = "previous_locales_sha256"
PUBLIC_ORIGINS = ("https://www.web-r.org", "https://web-r.org")
READER_FIELDS = ("title", "description", "data_markdown", "data_rcode", "data_rcode_result",
                 "data_rpackage", "data_meta")
TARGET_MOUNT = "/app/test-editorial-notebook.json"
MAX_BYTES = 2 << 20


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def source_digest(record):
    return digest(canonical({field: record[field] for field in READER_FIELDS if field != "data_meta"}))


def locale_digest(record):
    return digest(canonical(record["data_meta"].get("editorial_locales")))


def source_document(origin, identity):
    document = post(origin, "/webr/ajax_get_notebook_data/", {"notebook_id": identity, "source_only": "true"})
    record = document.get("item", {})
    if document.get("ok") is not True or document.get("can_edit") is not False or record.get("uuid_share") != identity:
        raise ValueError("public Notebook source changed")
    return record


def docker(*args, timeout=20):
    return subprocess.check_output(["/usr/bin/docker", *args], timeout=timeout, stderr=subprocess.PIPE)


def inspect(config):
    row, = json.loads(docker("inspect", config["container"]))
    mounts = [m for m in row["Mounts"] if m["Destination"] == TARGET_MOUNT]
    if (row["Id"] != config["container"] or row["Image"] != config["image"]
            or "APP_BASE_URL=" + ORIGIN not in row["Config"]["Env"]
            or len(mounts) != 1 or mounts[0]["Source"] != str(TARGET) or mounts[0]["RW"] is not False):
        raise RuntimeError("testgo reader binding changed")
    return row["State"]


def write_catalog(data, expected):
    descriptor = os.open(TARGET, os.O_RDWR | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "r+b") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        if stream.read(MAX_BYTES + 1) != expected:
            raise RuntimeError("testgo catalog changed concurrently")
        def replace(body):
            stream.seek(0)
            stream.write(body)
            stream.truncate()
            stream.flush()
            os.fsync(stream.fileno())
        try:
            replace(data)
        except OSError:
            replace(expected)
            raise


def installed_sha(config):
    return docker("exec", config["container"], "sha256sum", TARGET_MOUNT).decode().split()[0]


def post(origin, name, fields):
    request = Request(origin + name, data=urlencode(fields).encode(),
                      headers={"Origin": origin, "X-Statground-Synthetic-Probe": "true",
                               "Cache-Control": "no-cache"})
    with urlopen(request, timeout=5) as response:
        if response.geturl() != request.full_url:
            raise ValueError("Notebook reader redirected")
        return json.loads(response.read((8 << 20) + 1))


def reader_has_notebook(origin, record, *, exact_title=False):
    identity = str(uuid5(NAMESPACE_URL, "https://github.com/statground/web-r_contents/notebooks/" + record["id"]))
    path = f"/webr/notebook/view/{identity}/"
    fields = {"tag": "notebook", "page": 1, "page_size": 20, "source_only": "true"}
    if exact_title:
        fields.update(search_scope="title", txt_search=record["title"])
    listing = post(origin, "/blank/ajax_board/get_article_list/", fields)
    if (listing.get("ok") is False or any(listing.get(field) for field in ("pending", "partial", "partial_sections"))
            or sum(item.get("url") == path and item.get("title") == record["title"]
                   for item in listing["list"].values()) != 1):
        return False
    if not exact_title:
        return True
    document = post(origin, "/webr/ajax_get_notebook_data/", {"notebook_id": identity, "source_only": "true"})
    return (document.get("ok") is True and document.get("can_edit") is False
            and all(document["item"].get(field) == record[field] for field in READER_FIELDS))


def verify_reader(config, started, expected, record, *, native=False):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        try:
            state = inspect(config)
            if state["StartedAt"] != started:
                raise RuntimeError("testgo reader restarted during catalog verification")
            if (state["Health"]["Status"] == "healthy" and installed_sha(config) == expected
                    and reader_has_notebook(ORIGIN, record, exact_title=native)):
                return
        except (OSError, ValueError, KeyError, subprocess.SubprocessError):
            pass
        time.sleep(1)
    raise RuntimeError("testgo did not reload the mounted catalog")


def candidate(config, envelope):
    signature = bytes.fromhex(envelope.pop("signature"))
    Ed25519PublicKey.from_public_bytes(bytes.fromhex(config["public_key"])).verify(signature, canonical(envelope))
    request = envelope["request"]
    slug, = request["content_ids"]
    catalog = envelope["catalog"]
    record, = catalog["entries"]
    if (envelope["schema"] not in {STAGE, RETIRE, STAGE_LOCALES, RETIRE_LOCALES}
            or digest(canonical(request)) != envelope["job_id"]
            or not re.fullmatch("[a-f0-9]{64}", envelope["artifact_sha256"])
            or request["app"] != "webr" or request["job_type"] != "notebook.preview"
            or request["target_environment"] != "testgo" or request["repository"] != "statground/web-r_contents"
            or not re.fullmatch(r"\d{4}-\d{2}-\d{2}-[a-z0-9]+(?:-[a-z0-9]+)*", slug)
            or request["run_key"] != slug[:10] + "T09:30:00+09:00"
            or catalog["schema"] != SCHEMA or record["id"] != slug or record["created_at"] != request["run_key"]):
        raise ValueError("invalid signed testgo request")
    if envelope["schema"] in {STAGE_LOCALES, RETIRE_LOCALES}:
        locales = record["data_meta"].get("editorial_locales", {})
        if (locales.get("schema") != "webr.editorial-notebook-locales.v1"
                or len(locales.get("variants", {})) != 23 or envelope.get(LOCALE_BASE) != source_digest(record)
                or not re.fullmatch("[a-f0-9]{64}", envelope.get(PREVIOUS_LOCALES, ""))):
            raise ValueError("invalid signed testgo locale revision")
    return slug, record


def retire(config, before, catalog, record, existing, started, retired):
    slug = record["id"]
    if not all(reader_has_notebook(origin, record, exact_title=True) for origin in PUBLIC_ORIGINS):
        raise RuntimeError("both public readers must confirm the exact Notebook")
    fingerprint = (digest(canonical(record)) + "\n").encode()
    if retired.exists() and retired.read_bytes() != fingerprint:
        raise ValueError("retired Notebook differs from signed request")
    if existing:
        updated = canonical({**catalog, "entries": [row for row in catalog["entries"] if row["id"] != slug]})
        write_catalog(updated, before)
        try:
            verify_reader(config, started, digest(updated), record, native=True)
        except (OSError, RuntimeError, subprocess.SubprocessError):
            write_catalog(before, updated)
            raise
    else:
        updated = before
        verify_reader(config, started, digest(updated), record, native=True)
    if not retired.exists():
        with retired.open("xb") as receipt:
            receipt.write(fingerprint)
            receipt.flush()
            os.fsync(receipt.fileno())
    return {"state": "retired" if existing else "already_native", "id": slug, "sha256": digest(updated)}


def apply(config, envelope):
    action = envelope["schema"]
    slug, record = candidate(config, envelope)
    locale_revision = action in {STAGE_LOCALES, RETIRE_LOCALES}
    if locale_revision:
        identity = str(uuid5(NAMESPACE_URL, "https://github.com/statground/web-r_contents/notebooks/" + slug))
        public = [source_document(origin, identity) for origin in PUBLIC_ORIGINS]
        original_metadata = {key: value for key, value in record["data_meta"].items() if key != "editorial_locales"}
        if any(source_digest(document) != envelope[LOCALE_BASE]
               or {key: value for key, value in document["data_meta"].items() if key != "editorial_locales"} != original_metadata
               for document in public):
            raise ValueError("public source differs from the signed testgo locale revision")
        if action == STAGE_LOCALES and {locale_digest(document) for document in public} not in (
                {envelope[PREVIOUS_LOCALES]}, {locale_digest(record)}):
            raise ValueError("public locale revision differs from the signed testgo parent")
    with (TARGET.parent / "owned-test-editorial.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = inspect(config)
        if state["Health"]["Status"] != "healthy":
            raise RuntimeError("testgo reader is not ready for staging")
        if not stat.S_ISREG(TARGET.lstat().st_mode):
            raise RuntimeError("testgo catalog type changed")
        before = TARGET.read_bytes()
        catalog = json.loads(before)
        if len(before) > MAX_BYTES or catalog["schema"] != SCHEMA:
            raise ValueError("invalid installed testgo catalog")
        existing = [row for row in catalog["entries"] if row["id"] == slug]
        local_key = slug + "." + digest(canonical(record)) if locale_revision else slug
        backup = TARGET.parent / (local_key + ".owned-testgo-before.json")
        retired = TARGET.parent / (local_key + ".owned-testgo-retired.sha256")
        if existing and existing != [record] and not (
                action == STAGE_LOCALES and len(existing) == 1 and source_digest(existing[0]) == envelope[LOCALE_BASE]
                and locale_digest(existing[0]) == envelope[PREVIOUS_LOCALES]
                and {k: v for k, v in existing[0]["data_meta"].items() if k != "editorial_locales"}
                == {k: v for k, v in record["data_meta"].items() if k != "editorial_locales"}):
            raise ValueError("testgo candidate requires reconciliation")
        if action in {RETIRE, RETIRE_LOCALES}:
            return retire(config, before, catalog, record, existing, state["StartedAt"], retired)
        if retired.exists():
            if retired.read_text().strip() != digest(canonical(record)) or existing:
                raise ValueError("retired Notebook requires reconciliation")
            verify_reader(config, state["StartedAt"], digest(before), record, native=True)
            return {"state": "already_native", "id": slug, "sha256": digest(before)}
        if existing == [record]:
            verify_reader(config, state["StartedAt"], digest(before), record, native=locale_revision)
            return {"state": "already_present", "id": slug, "sha256": digest(before)}
        entries = [record if item["id"] == slug else item for item in catalog["entries"]] if existing else catalog["entries"] + [record]
        updated = canonical({**catalog, "entries": entries})
        if len(updated) > MAX_BYTES:
            raise ValueError("testgo catalog size limit")
        if backup.exists() and backup.read_bytes() != before:
            raise ValueError("testgo rollback baseline changed")
        if not backup.exists():
            with backup.open("xb") as out:
                out.write(before)
                out.flush()
                os.fsync(out.fileno())
        write_catalog(updated, before)
        try:
            verify_reader(config, state["StartedAt"], digest(updated), record, native=locale_revision)
        except (OSError, RuntimeError, subprocess.SubprocessError):
            write_catalog(before, updated)
            raise
        return {"state": "applied", "id": slug, "sha256": digest(updated)}


def main():
    os.umask(0o077)
    raw = sys.stdin.buffer.read(MAX_BYTES + 1)
    config_stat = CONFIG.lstat()
    target_directory = TARGET.parent.lstat()
    if (os.geteuid() != 0 or not stat.S_ISREG(config_stat.st_mode) or config_stat.st_uid != 0
            or config_stat.st_mode & 0o022 or not stat.S_ISDIR(target_directory.st_mode)
            or target_directory.st_uid != 0 or target_directory.st_mode & 0o022
            or TARGET.parent.resolve() != TARGET.parent or len(raw) > MAX_BYTES):
        raise SystemExit("testgo writer boundary")
    print(json.dumps(apply(json.loads(CONFIG.read_bytes()), json.loads(raw)), separators=(",", ":")))


if __name__ == "__main__":
    main()
