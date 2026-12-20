"""Content-addressed public Workshop cover assets in a Community release."""

import hashlib
import re
from pathlib import Path

WORKSHOP_COVER_DIR = "community/ko/workshop/covers"
WORKSHOP_COVER_PATH = re.compile(rf"{WORKSHOP_COVER_DIR}/([0-9a-f]{{64}})\.webp")
MAX_COVER_BYTES = 1 << 20


def validate_cover(path: str, body: bytes) -> None:
    match = WORKSHOP_COVER_PATH.fullmatch(path)
    if (match is None or not 12 <= len(body) <= MAX_COVER_BYTES
            or body[:4] != b"RIFF" or body[8:12] != b"WEBP"
            or hashlib.sha256(body).hexdigest() != match[1]):
        raise ValueError("Workshop cover bytes do not match their WebP content address")


def read_cover(root: Path, path: str) -> bytes:
    if not WORKSHOP_COVER_PATH.fullmatch(path):
        raise ValueError("Workshop cover path is outside the immutable cover namespace")
    target = root / path
    if target.resolve(strict=True) != target or not target.is_file():
        raise ValueError("Workshop cover is not a regular asset in the committed root")
    with target.open("rb") as stream:
        body = stream.read(MAX_COVER_BYTES + 1)
    validate_cover(path, body)
    return body
