"""Select exact owner-verified editorial inputs for an existing native export."""

import os
from pathlib import Path
import re
import stat

from materialize_community_publication_runtime import OWNER_INPUT_DIR
from owned_publication import Blocked, HEX, digest, matches, private_path, strict_json


SCHEMA = "webr.r-community.editorial-export-handoff.v1"
PACKET_SELECTION_SCHEMA = "webr.r-community.editorial-packet-selection.v1"
INPUT_NAME = re.compile(r"[a-z0-9][a-z0-9._-]{0,120}[.]json")
MAX_SETTINGS_BYTES = 64 * 1024


def editorial_path(path):
    path = Path(path).absolute()
    if path.resolve() != path or path.is_relative_to(OWNER_INPUT_DIR):
        raise Blocked("community_editorial_handoff_path")
    return path


def read_settings(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    with os.fdopen(descriptor, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise Blocked("community_editorial_handoff_custody")
        source = stream.read(MAX_SETTINGS_BYTES + 1)
    if not source or len(source) > MAX_SETTINGS_BYTES:
        raise Blocked("community_editorial_handoff_size")
    document = strict_json(source)
    if not isinstance(document, dict):
        raise Blocked("community_editorial_handoff_format")
    return document, digest(source)


def read_handoff(path, authority):
    """An older parent can be retained as evidence without replaying its inputs."""
    path = editorial_path(path)
    root = private_path(path.parent, directory=True)
    handoff, checksum = read_settings(path)
    packet_selected = handoff.get("schema") == PACKET_SELECTION_SCHEMA
    if packet_selected:
        if (set(handoff) != {"schema", "packet_id", "handoff_sha256"}
                or not matches(HEX, handoff["packet_id"]) or not matches(HEX, handoff["handoff_sha256"])):
            raise Blocked("community_editorial_packet_selection")
        root = private_path(editorial_path(root / "outbox" / handoff["packet_id"]), directory=True)
        expected = handoff["handoff_sha256"]
        handoff, actual = read_settings(root / "editorial-handoff.json")
        if actual != expected:
            raise Blocked("community_editorial_packet_handoff_digest")
    if (set(handoff) != {"schema", "expected_community_authority", "inputs"}
            or handoff["schema"] != SCHEMA
            or not matches(HEX, handoff["expected_community_authority"]) or not matches(HEX, authority)):
        raise Blocked("community_editorial_handoff_format")
    inputs = handoff["inputs"]
    if not isinstance(inputs, dict) or not inputs or set(inputs) - {"locales", "covers"}:
        raise Blocked("community_editorial_handoff_selection")
    candidate_hashes = {}
    allowed_fields = {"file", "sha256", "candidate_sha256"}
    required_fields = allowed_fields if packet_selected else {"file", "sha256"}
    for kind, spec in inputs.items():
        if (not isinstance(spec, dict) or not required_fields <= spec.keys() <= allowed_fields
                or not matches(INPUT_NAME, spec["file"]) or spec["file"] == path.name
                or not matches(HEX, spec["sha256"])):
            raise Blocked("community_editorial_handoff_selection")
        if "candidate_sha256" in spec:
            if not matches(HEX, spec["candidate_sha256"]):
                raise Blocked("community_editorial_packet_candidate_digest")
            candidate_hashes[kind] = spec["candidate_sha256"]
    report = {"editorial_handoff_sha256": checksum, "editorial_handoff_status": "parent_changed"}
    if handoff["expected_community_authority"] != authority:
        return {}, report

    settings = {}
    for kind, spec in inputs.items():
        config, current = read_settings(root / spec["file"])
        if current != spec["sha256"]:
            raise Blocked("community_editorial_handoff_digest")
        candidate_file = f"{kind}-candidate.json"
        if packet_selected and config.get("candidate") != candidate_file:
            raise Blocked("community_editorial_packet_candidate_path")
        if kind in candidate_hashes and config.get("candidate") == candidate_file:
            config["candidate"] = str(root / candidate_file)
        settings[kind] = config
    report["editorial_handoff_status"] = "selected"
    if candidate_hashes:
        report["editorial_packet_candidate_sha256"] = candidate_hashes
    return settings, report
