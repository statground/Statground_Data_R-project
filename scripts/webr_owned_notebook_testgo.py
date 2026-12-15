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
import tempfile
import time
from urllib.request import urlopen

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey


CONFIG = Path("/etc/webr-owned-notebook-testgo.json")
ORIGIN = "https://testgo.web-r.org"
TARGET = Path("/home/.webr-testgo-hdd/operations/notebook-native-overlay-retirement-20261213/catalog.json")
SCHEMA = "webr.test-editorial-catalog.v1"
TARGET_MOUNT = "/app/test-editorial-notebook.json"
MAX_BYTES = 2 << 20


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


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


def atomic_write(data, metadata):
    descriptor, name = tempfile.mkstemp(prefix=".owner-notebook-", dir=TARGET.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            os.fchown(stream.fileno(), metadata.st_uid, metadata.st_gid)
            os.fchmod(stream.fileno(), stat.S_IMODE(metadata.st_mode))
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, TARGET)
        directory = os.open(TARGET.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(name).unlink(missing_ok=True)


def installed_sha(config):
    return docker("exec", config["container"], "sha256sum", TARGET_MOUNT).decode().split()[0]


def restart_and_verify(config, expected):
    docker("restart", "--time", "10", config["container"], timeout=35)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if inspect(config)["Health"]["Status"] == "healthy":
                for path in ("/healthz", "/readyz", "/community/", "/workshop/"):
                    with urlopen(ORIGIN + path, timeout=5) as response:
                        if response.status != 200 or response.url != ORIGIN + path:
                            raise RuntimeError("testgo route is not ready")
                if installed_sha(config) != expected:
                    raise RuntimeError("testgo bound catalog differs")
                return
        except (OSError, RuntimeError, subprocess.SubprocessError):
            pass
        time.sleep(2)
    raise RuntimeError("testgo reader failed verification")


def candidate(config, envelope):
    signature = bytes.fromhex(envelope.pop("signature"))
    Ed25519PublicKey.from_public_bytes(bytes.fromhex(config["public_key"])).verify(signature, canonical(envelope))
    request = envelope["request"]
    slug, = request["content_ids"]
    catalog = envelope["catalog"]
    record, = catalog["entries"]
    if (envelope["schema"] != "webr.owned-notebook-testgo-stage.v1" or digest(canonical(request)) != envelope["job_id"]
            or not re.fullmatch("[a-f0-9]{64}", envelope["artifact_sha256"])
            or request["app"] != "webr" or request["job_type"] != "notebook.preview"
            or request["target_environment"] != "testgo" or request["repository"] != "statground/web-r_contents"
            or not re.fullmatch(r"\d{4}-\d{2}-\d{2}-[a-z0-9]+(?:-[a-z0-9]+)*", slug)
            or request["run_key"] != slug[:10] + "T09:30:00+09:00"
            or catalog["schema"] != SCHEMA or record["id"] != slug or record["created_at"] != request["run_key"]):
        raise ValueError("invalid signed testgo request")
    return slug, record


def apply(config, envelope):
    slug, record = candidate(config, envelope)
    with (TARGET.parent / "owned-test-editorial.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if inspect(config)["Health"]["Status"] != "healthy":
            raise RuntimeError("testgo reader is not ready for staging")
        metadata = TARGET.lstat()
        if not stat.S_ISREG(metadata.st_mode):
            raise RuntimeError("testgo catalog type changed")
        before = TARGET.read_bytes()
        catalog = json.loads(before)
        if len(before) > MAX_BYTES or catalog["schema"] != SCHEMA:
            raise ValueError("invalid installed testgo catalog")
        existing = [row for row in catalog["entries"] if row["id"] == slug]
        backup = TARGET.parent / (slug + ".owned-testgo-before.json")
        if existing and (existing != [record] or installed_sha(config) != digest(before)):
            if existing != [record] or not backup.is_file():
                raise ValueError("testgo candidate requires reconciliation")
        elif existing:
            return {"state": "already_present", "id": slug, "sha256": digest(before)}
        if existing:
            updated, before = before, backup.read_bytes()
        else:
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
            atomic_write(updated, metadata)
        try:
            restart_and_verify(config, digest(updated))
        except (OSError, RuntimeError, subprocess.SubprocessError):
            atomic_write(before, metadata)
            restart_and_verify(config, digest(before))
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
