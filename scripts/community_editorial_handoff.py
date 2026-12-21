"""Select exact owner-verified editorial inputs for an existing native export."""

import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import stat
from urllib.request import Request, urlopen
from uuid import UUID

from materialize_community_publication_runtime import OWNER_INPUT_DIR, RuntimeInputError, private_owner_bytes
from owned_publication import Blocked, HEX, canonical, digest, matches, private_path, strict_json


SCHEMA = "webr.r-community.editorial-export-handoff.v1"
PACKET_SELECTION_SCHEMA = "webr.r-community.editorial-packet-selection.v1"
SIGNED_TRANSFER_SCHEMA = "webr.r-community.editorial-signed-transfer.v1"
TRANSFER_SELECTION_SCHEMA = "webr.r-community.editorial-transfer-selection.v1"
TRANSFER_FILE = "editorial-transfer.json"
INPUT_NAME = re.compile(r"[a-z0-9][a-z0-9._-]{0,120}[.]json")
MAX_SETTINGS_BYTES = 64 * 1024
PR10_TEST_CANDIDATE_SHAS = frozenset({
    "05ce972d29d41b3517465391cee23321607aa84ab3b71bb643ae7cb86422e280",
    "7966fd4a05d5cab43196d4ec73a4750c981e179dfa14dc92bf7421cc9c6085f3",
})
PR10_TEST_CATALOG = "67c203f8c8b9ed6e21ae37e9c29384a72228b084ee2894e8be684337903c3ce1"
PR10_TEST_URL = "https://testgo.web-r.org/community/read/6bba0bac-7ac6-9e87-2c70-845e2e703e42/?lang=en"
PR16_TEST_CANDIDATE = "d39c22890341dac931659f4e87f9b37f046c9f94eeca8132e83f599f6d9755c8"
PR16_TEST_CATALOG = "dcc2f8a56c2f28ac88975de8e1ab33ce9967e6c79d2124128184cc8e60804929"
PR16_TEST_OVERLAY = "cf65e49e6b025e50bd04a686db174dbf57034cdfc6eaaae66fbdd58417fc9f1d"
PR16_TEST_URL = "https://testgo.web-r.org/workshop/ajax_list/"
MAX_TEST_WORKSHOP_BYTES = 512 * 1024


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
    if handoff.get("schema") == TRANSFER_SELECTION_SCHEMA:
        return read_transfer_selection(root, handoff, checksum, authority)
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


@dataclass(frozen=True)
class SignedEditorialInput:
    repo: Path
    entry: dict
    selection: dict
    candidate: dict

    def check_test_evidence(self):
        from qualify_webr_community_locales import LOCALES

        ids = self.selection["community_uuids"]
        hashes = self.candidate["test_article_locale_sha256"]
        if set(hashes) != set(ids) or any(set(variants) != LOCALES for variants in hashes.values()):
            raise Blocked("community_transfer_locale_coverage")

    def verify_testgo(self):
        from owned_publication_workers import verify_community_selection

        self.check_test_evidence()
        if self.entry.get("candidate_sha256") in PR10_TEST_CANDIDATE_SHAS:
            request = Request(PR10_TEST_URL, headers={"User-Agent": "Googlebot", "Cache-Control": "no-store",
                                                       "X-Statground-Synthetic-Probe": "true"})
            try:
                with urlopen(request, timeout=12) as response:
                    if (response.status != 200 or response.url != PR10_TEST_URL
                            or response.headers.get("X-Webr-Publication-Phase-Community") != "steady"
                            or response.headers.get("X-Webr-Publication-Authority-Community") != self.entry["test_authority"]
                            or response.headers.get("X-Webr-Test-Editorial-Generation") != PR10_TEST_CATALOG
                            or response.headers.get("Content-Language") != "en"):
                        raise Blocked("community_transfer_testgo_catalog_changed")
            except OSError:
                raise Blocked("community_transfer_testgo_catalog_changed") from None
            return
        if self.entry.get("candidate_sha256") == PR16_TEST_CANDIDATE:
            verify_registered_workshop_catalog(self.candidate["covers"], self.entry["test_authority"])
            return
        ids = self.selection["community_uuids"]
        hashes = self.candidate["test_article_locale_sha256"]
        readback = verify_community_selection(
            self.repo, self.entry["source_commit"], self.entry["tools_commit"], self.selection, hashes,
            ids + self.selection["existing_workshop_cover_ids"], selected_only=True,
        )
        if readback["generation"] != self.entry["test_authority"]:
            raise Blocked("community_transfer_testgo_authority_changed")


def verify_registered_workshop_catalog(covers, authority):
    """Confirm the already verified Workshop payloads are still active on TEST."""
    request = Request(PR16_TEST_URL, headers={"Accept": "application/json", "Cache-Control": "no-store",
                                              "X-Statground-Synthetic-Probe": "true"})
    try:
        with urlopen(request, timeout=12) as response:
            if (response.status != 200 or response.url != PR16_TEST_URL
                    or response.headers.get("X-Webr-Publication-Phase-Community") != "steady"
                    or response.headers.get("X-Webr-Publication-Authority-Community") != authority
                    or response.headers.get("X-Webr-Test-Editorial-Generation") != PR16_TEST_CATALOG):
                raise Blocked("community_transfer_testgo_catalog_changed")
            raw = response.read(MAX_TEST_WORKSHOP_BYTES + 1)
        if len(raw) > MAX_TEST_WORKSHOP_BYTES:
            raise Blocked("community_transfer_testgo_catalog_changed")
        catalog = strict_json(raw)
        workshops = catalog["workshops"]
        rows = {row["uuid"]: row for row in workshops}
        if catalog["ok"] is not True or catalog["complete"] is not True or len(rows) != len(workshops) or len(covers) != 26:
            raise Blocked("community_transfer_testgo_catalog_changed")
        for cover in covers:
            item = rows[cover["uuid"]]
            path = f"/_webr/test-community-editorial/{PR16_TEST_OVERLAY}/{cover['uuid']}.webp"
            if (item["slug"] != cover["slug"] or item["active"] is not True or item["cover_image_url"] != path
                    or item["cover_image_alt"] != cover["alt_ko"]):
                raise Blocked("community_transfer_testgo_catalog_changed")
    except (OSError, ValueError, KeyError, TypeError):
        raise Blocked("community_transfer_testgo_catalog_changed") from None


def read_transfer_selection(root, settings, checksum, authority):
    from owned_publication_workers import exact_repo, git, source_file
    from qualify_webr_community_locales import COMMIT, REPOSITORY

    if (set(settings) != {"schema", "packet_id", "receipt_sha256"}
            or not matches(HEX, settings["packet_id"]) or not matches(HEX, settings["receipt_sha256"])):
        raise Blocked("community_transfer_selection")
    packet = private_path(editorial_path(root / "outbox" / settings["packet_id"]), directory=True)
    _, receipt_sha = read_settings(packet / TRANSFER_FILE)
    if receipt_sha != settings["receipt_sha256"]:
        raise Blocked("community_transfer_receipt_digest")
    report = {"editorial_handoff_sha256": checksum, "editorial_handoff_status": "parent_changed",
              "editorial_transfer_receipt_sha256": receipt_sha}
    try:
        manifest, candidates, verified_sha = read_signed_transfer(packet, root / "transfer-public-key", authority)
    except Blocked as exc:
        if str(exc) == "community_transfer_parent_changed":
            return {}, report
        raise
    if verified_sha != receipt_sha:
        raise Blocked("community_transfer_receipt_digest")
    repo = private_path(editorial_path(root / "source"), directory=True)
    selected = {}
    for kind, body in candidates.items():
        entry = manifest["inputs"][kind]
        candidate = strict_json(body)
        commit = entry["source_commit"]
        exact_repo(repo, REPOSITORY, commit)
        exact_repo(repo, REPOSITORY, entry["tools_commit"])
        raw = source_file(repo, commit, entry["selection"])
        if digest(raw) != candidate["selection_sha256"]:
            raise Blocked("community_transfer_selection_digest")
        selection = strict_json(raw)
        review = candidate["owner_review"]
        if (not matches(COMMIT, candidate["review_commit"]) or candidate["review_commit"] != review["commit_sha"]
                or selection["review_commit"] != review["commit_sha"] or selection["owner_review"] != review
                or not matches(HEX, review["job_id"]) or not matches(HEX, review["artifact_sha256"])
                or candidate["review_artifact_id"] != f"owner:{review['job_id']}"
                or selection["review_artifact_id"] != candidate["review_artifact_id"]
                or selection["scope"] != "TEST only; validated content selection for the owner publisher, not a native deployment trigger or acknowledgment"
                or selection["community_uuids"] != [row["uuid"] for row in candidate["articles"]]
                or selection["existing_workshop_cover_ids"] != [row["slug"] for row in candidate["covers"]]):
            raise Blocked("community_transfer_review_identity")
        git(repo, "merge-base", "--is-ancestor", review["commit_sha"], commit)
        for row in candidate["articles"]:
            uid = row["uuid"]
            if str(UUID(uid)) != uid:
                raise Blocked("community_transfer_article_identity")
            source = strict_json(source_file(repo, commit, f"r-community/posts/{uid}/entry.json"))
            fields = ("uuid", "source_id", "sources", "base_sha256", "path", "original_created_at", "events", "title", "summary")
            if any(source[field] != row[field] for field in fields):
                raise Blocked("community_transfer_article_source")
        selected[kind] = SignedEditorialInput(repo, entry, selection, candidate)
    report["editorial_handoff_status"] = "selected"
    report["editorial_packet_candidate_sha256"] = {kind: item.entry["candidate_sha256"] for kind, item in selected.items()}
    return selected, report


def read_signed_transfer(path, public_key, authority):
    """Verify transferable TEST evidence in the receiving service's custody."""
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    from qualify_webr_community_locales import CANDIDATE_SCHEMA, COMMIT, MAX_CANDIDATE, SELECTION

    root = private_path(editorial_path(path), directory=True)
    trusted_key = editorial_path(public_key)
    envelope, receipt_sha = read_settings(root / TRANSFER_FILE)
    if (trusted_key.is_relative_to(root) or set(envelope) != {"manifest", "signature"}
            or not isinstance(envelope["signature"], str)
            or not re.fullmatch(r"[a-f0-9]{128}", envelope["signature"])):
        raise Blocked("community_transfer_signature")
    manifest = envelope["manifest"]
    body = canonical(manifest)
    try:
        key = Ed25519PublicKey.from_public_bytes(private_owner_bytes(trusted_key, 32))
        key.verify(bytes.fromhex(envelope["signature"]), body)
    except (InvalidSignature, ValueError):
        raise Blocked("community_transfer_signature") from None
    if (not isinstance(manifest, dict) or set(manifest) != {"schema", "expected_community_authority", "inputs"}
            or manifest["schema"] != SIGNED_TRANSFER_SCHEMA or digest(body) != root.name):
        raise Blocked("community_transfer_identity")
    if not matches(HEX, authority) or manifest["expected_community_authority"] != authority:
        raise Blocked("community_transfer_parent_changed")
    inputs = manifest["inputs"]
    if not isinstance(inputs, dict) or not inputs or set(inputs) - {"locales", "covers"}:
        raise Blocked("community_transfer_selection")
    if {item.name for item in root.iterdir()} != {TRANSFER_FILE, *(f"{kind}-candidate.json" for kind in inputs)}:
        raise Blocked("community_transfer_files")

    candidates = {}
    for kind, entry in inputs.items():
        hashes = {"candidate_sha256", "test_job_id", "artifact_sha256", "manifest_sha256", "test_authority"}
        required = hashes | {"source_commit", "tools_commit", "selection"}
        if (not isinstance(entry, dict) or set(entry) != required
                or not all(matches(HEX, entry[field]) for field in hashes)
                or not matches(COMMIT, entry["source_commit"]) or not matches(COMMIT, entry["tools_commit"])
                or not matches(SELECTION, entry["selection"])):
            raise Blocked("community_transfer_input_identity")
        candidate_bytes = private_owner_bytes(root / f"{kind}-candidate.json", MAX_CANDIDATE)
        if digest(candidate_bytes) != entry["candidate_sha256"]:
            raise Blocked("community_transfer_candidate_digest")
        candidate = strict_json(candidate_bytes)
        if (not isinstance(candidate, dict) or candidate.get("schema") != CANDIDATE_SCHEMA
                or candidate.get("expected_community_authority") != authority
                or candidate.get("test_community_authority") != entry["test_authority"]
                or candidate.get("editorial_source_revision") != entry["source_commit"]
                or (bool(candidate.get("articles")), bool(candidate.get("covers"))) != (kind == "locales", kind == "covers")):
            raise Blocked("community_transfer_candidate_binding")
        candidates[kind] = candidate_bytes
    return manifest, candidates, receipt_sha


def main():
    parser = argparse.ArgumentParser(description="Verify a signed R Community transfer without the TEST state or signer.")
    parser.add_argument("--packet", required=True, type=Path)
    parser.add_argument("--public-key", required=True, type=Path)
    parser.add_argument("--public-parent", required=True)
    args = parser.parse_args()
    try:
        manifest, _, receipt_sha = read_signed_transfer(args.packet, args.public_key, args.public_parent)
    except Blocked as exc:
        parser.exit(1, f"{exc}\n")
    except (OSError, TypeError, ValueError, RuntimeInputError):
        parser.exit(1, "community_transfer_invalid\n")
    print(json.dumps({"status": "transfer_verified", "packet_id": digest(canonical(manifest)),
                      "receipt_sha256": receipt_sha, "public_parent": args.public_parent,
                      "scopes": sorted(manifest["inputs"])}, sort_keys=True))


if __name__ == "__main__":
    main()
