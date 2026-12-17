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
PUBLIC_ORIGINS = ("https://www.web-r.org", "https://web-r.org")
READER_FIELDS = ("title", "description", "data_markdown", "data_rcode", "data_rcode_result",
                 "data_rpackage", "data_meta")
TARGET_MOUNT = "/app/test-editorial-notebook.json"
MAX_BYTES = 2 << 20


class ReaderRefused(RuntimeError):
    """The selected testgo reader could not be safely used."""


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def docker(*args, timeout=20):
    return subprocess.check_output(["/usr/bin/docker", *args], timeout=timeout, stderr=subprocess.PIPE)


def inspect(config):
    try:
        row, = json.loads(docker("inspect", "--type", "container", config["container"]))
    except subprocess.CalledProcessError as exc:
        message = exc.stderr or b""
        if b"No such object:" in message or b"No such container:" in message:
            raise ReaderRefused("testgo_reader_binding_changed") from None
        raise ReaderRefused("testgo_reader_lookup_failed") from None
    except (OSError, ValueError, subprocess.TimeoutExpired):
        raise ReaderRefused("testgo_reader_lookup_failed") from None
    mounts = [m for m in row["Mounts"] if m["Destination"] == TARGET_MOUNT]
    if (row["Id"] != config["container"] or row["Image"] != config["image"]
            or "APP_BASE_URL=" + ORIGIN not in row["Config"]["Env"]
            or len(mounts) != 1 or mounts[0]["Source"] != str(TARGET) or mounts[0]["RW"] is not False):
        raise ReaderRefused("testgo_reader_binding_changed")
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
    fields = {"tag": "notebook", "page": 1, "page_size": 20}
    if exact_title:
        fields.update(search_scope="title", txt_search=record["title"])
    listing = post(origin, "/blank/ajax_board/get_article_list/", fields)
    if (listing.get("ok") is False or any(listing.get(field) for field in ("pending", "partial", "partial_sections"))
            or sum(item.get("url") == path and item.get("title") == record["title"]
                   for item in listing["list"].values()) != 1):
        return False
    if not exact_title:
        return True
    document = post(origin, "/webr/ajax_get_notebook_data/", {"notebook_id": identity})
    return (document.get("ok") is True and document.get("can_edit") is False
            and all(document["item"].get(field) == record[field] for field in READER_FIELDS))


def verify_reader(config, started, expected, record, *, native=False):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        try:
            state = inspect(config)
            if state["StartedAt"] != started:
                raise ReaderRefused("testgo_reader_restarted")
            if (state["Health"]["Status"] == "healthy" and installed_sha(config) == expected
                    and reader_has_notebook(ORIGIN, record, exact_title=native)):
                return
        except (OSError, ValueError, KeyError, subprocess.SubprocessError):
            pass
        time.sleep(1)
    raise ReaderRefused("testgo_reader_readback_timeout")


def candidate(config, envelope):
    signature = bytes.fromhex(envelope.pop("signature"))
    Ed25519PublicKey.from_public_bytes(bytes.fromhex(config["public_key"])).verify(signature, canonical(envelope))
    request = envelope["request"]
    slug, = request["content_ids"]
    catalog = envelope["catalog"]
    record, = catalog["entries"]
    if (envelope["schema"] not in {STAGE, RETIRE} or digest(canonical(request)) != envelope["job_id"]
            or not re.fullmatch("[a-f0-9]{64}", envelope["artifact_sha256"])
            or request["app"] != "webr" or request["job_type"] != "notebook.preview"
            or request["target_environment"] != "testgo" or request["repository"] != "statground/web-r_contents"
            or not re.fullmatch(r"\d{4}-\d{2}-\d{2}-[a-z0-9]+(?:-[a-z0-9]+)*", slug)
            or request["run_key"] != slug[:10] + "T09:30:00+09:00"
            or catalog["schema"] != SCHEMA or record["id"] != slug or record["created_at"] != request["run_key"]):
        raise ValueError("invalid signed testgo request")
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
    with (TARGET.parent / "owned-test-editorial.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = inspect(config)
        if state["Health"]["Status"] != "healthy":
            raise ReaderRefused("testgo_reader_not_ready")
        if not stat.S_ISREG(TARGET.lstat().st_mode):
            raise RuntimeError("testgo catalog type changed")
        before = TARGET.read_bytes()
        catalog = json.loads(before)
        if len(before) > MAX_BYTES or catalog["schema"] != SCHEMA:
            raise ValueError("invalid installed testgo catalog")
        existing = [row for row in catalog["entries"] if row["id"] == slug]
        backup = TARGET.parent / (slug + ".owned-testgo-before.json")
        retired = TARGET.parent / (slug + ".owned-testgo-retired.sha256")
        if existing and existing != [record]:
            raise ValueError("testgo candidate requires reconciliation")
        if action == RETIRE:
            return retire(config, before, catalog, record, existing, state["StartedAt"], retired)
        if retired.exists():
            if retired.read_text().strip() != digest(canonical(record)) or existing:
                raise ValueError("retired Notebook requires reconciliation")
            verify_reader(config, state["StartedAt"], digest(before), record, native=True)
            return {"state": "already_native", "id": slug, "sha256": digest(before)}
        if existing:
            verify_reader(config, state["StartedAt"], digest(before), record)
            return {"state": "already_present", "id": slug, "sha256": digest(before)}
        updated = canonical({**catalog, "entries": catalog["entries"] + [record]})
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
            verify_reader(config, state["StartedAt"], digest(updated), record)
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
    try:
        result = apply(json.loads(CONFIG.read_bytes()), json.loads(raw))
    except ReaderRefused as exc:
        raise SystemExit(str(exc)) from None
    print(json.dumps(result, separators=(",", ":")))


if __name__ == "__main__":
    main()
