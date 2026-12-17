"""Stage an immutable owner handoff from signed R Community TEST evidence."""

import argparse
import fcntl
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import BadZipFile

from community_editorial_handoff import PACKET_SELECTION_SCHEMA, SCHEMA, SIGNED_TRANSFER_SCHEMA, TRANSFER_FILE, editorial_path, read_settings
from materialize_community_publication_runtime import RuntimeInputError, private_owner_bytes, write_owner_only
from owned_publication import Blocked, HEX, canonical, digest, matches, private_path, strict_json
from owned_publication_workers import source_file, verify_community_selection
from qualify_webr_community_locales import MAX_CANDIDATE, reviewed_locale_candidate
from qualify_webr_workshop_covers import reviewed_cover_candidate


def checked_input(kind, path):
    path = editorial_path(path)
    settings, _ = read_settings(path)
    if isinstance(settings.get("candidate"), str):
        candidate = Path(settings["candidate"])
        if not candidate.is_absolute():
            if candidate.name != str(candidate):
                raise Blocked("community_editorial_packet_candidate_path")
            settings["candidate"] = str(path.parent / candidate)
    if kind == "locales":
        if set(settings) != {"state", "candidate", "selection", "test_job_id", "archive_root"}:
            raise Blocked("community_editorial_locale_settings")
        state = private_path(Path(settings["state"]).absolute(), directory=True)
        body = private_owner_bytes(Path(settings["candidate"]), MAX_CANDIDATE)
        reviewed = reviewed_locale_candidate(state, body, settings["test_job_id"], settings["selection"],
                                             Path(settings["archive_root"]))
        settings["archive_root"] = str(Path(settings["archive_root"]).absolute())
    elif kind == "covers":
        reviewed = reviewed_cover_candidate(settings)
    else:
        raise Blocked("community_editorial_handoff_selection")
    settings["state"] = str(Path(settings["state"]).absolute())
    return settings, reviewed


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def store_packet(directory, files, *, before_create=None):
    lock = os.open(directory.parent / ".editorial-stage.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if directory.exists() or directory.is_symlink():
            existing = private_path(directory, directory=True)
            if ({entry.name for entry in existing.iterdir()} != set(files) or any(
                    private_owner_bytes(existing / name, MAX_CANDIDATE) != body for name, body in files.items())):
                raise Blocked("community_editorial_packet_conflict")
            return False
        if before_create is not None:
            before_create()
        with TemporaryDirectory(prefix=".editorial-stage-", dir=directory.parent) as scratch:
            temporary = Path(scratch)
            for name, body in files.items():
                write_owner_only(temporary / name, body)
            sync_directory(temporary)
            temporary.rename(directory)
            sync_directory(directory.parent)
        return True
    finally:
        os.close(lock)


def checked_candidates(inputs):
    if not inputs or set(inputs) - {"locales", "covers"}:
        raise Blocked("community_editorial_handoff_selection")
    checked = {kind: checked_input(kind, path) for kind, path in sorted(inputs.items())}
    parents = {reviewed.candidate["expected_community_authority"] for _, reviewed in checked.values()}
    if len(parents) != 1:
        raise Blocked("community_editorial_packet_parent_changed")
    return checked, parents.pop()


def stage(root, inputs):
    root = private_path(editorial_path(root), directory=True)
    checked, authority = checked_candidates(inputs)
    identity = {kind: {**settings, "candidate": digest(reviewed.candidate_bytes)}
                for kind, (settings, reviewed) in checked.items()}
    packet_id = digest(canonical({"schema": PACKET_SELECTION_SCHEMA, "expected_community_authority": authority,
                                  "inputs": identity}))
    directory = root / packet_id
    files, handoff_inputs = {}, {}
    for kind, (settings, reviewed) in checked.items():
        candidate_name = f"{kind}-candidate.json"
        settings_name = f"{kind}-settings.json"
        files[candidate_name] = reviewed.candidate_bytes
        files[settings_name] = canonical({**settings, "candidate": candidate_name})
        handoff_inputs[kind] = {"file": settings_name, "sha256": digest(files[settings_name]),
                                "candidate_sha256": identity[kind]["candidate"]}
    files["editorial-handoff.json"] = canonical({"schema": SCHEMA, "expected_community_authority": authority,
                                                "inputs": handoff_inputs})
    checksum = digest(files["editorial-handoff.json"])
    files["packet-selection.json"] = canonical({"schema": PACKET_SELECTION_SCHEMA, "packet_id": packet_id,
                                                "handoff_sha256": checksum})
    created = store_packet(directory, files)
    return {"status": "staged", "created": created, "packet_id": packet_id,
            "handoff": str(directory / "editorial-handoff.json"),
            "handoff_sha256": checksum, "packet_selection": str(directory / "packet-selection.json"),
            "scopes": sorted(checked)}


def verify_refreshed_test_authority(settings, reviewed, test_authority):
    if reviewed.test_readback["generation"] == test_authority:
        return
    repo = Path(reviewed.approval["repository_path"])
    revision = reviewed.request["commit_sha"]
    selection = strict_json(source_file(repo, revision, settings["selection"]))
    current = verify_community_selection(
        repo, revision, reviewed.approval["tools_commit"], selection,
        reviewed.candidate["test_article_locale_sha256"], reviewed.request["content_ids"],
        selected_only=True,
    )
    expected = {**reviewed.test_readback, "generation": test_authority}
    if {**current, "scope": "live-test"} != expected:
        raise Blocked("community_transfer_testgo_readback_changed")


def stage_signed_transfer(root, inputs, signer_path, *, test_authority=None):
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    root = private_path(editorial_path(root), directory=True)
    checked, authority = checked_candidates(inputs)
    if test_authority is not None and not matches(HEX, test_authority):
        raise Blocked("community_transfer_testgo_authority")
    signer_path = editorial_path(signer_path)
    if any(signer_path == Path(settings["state"]) / "receipt.key" for settings, _ in checked.values()):
        raise Blocked("community_transfer_signer_scope")
    manifest = {"schema": SIGNED_TRANSFER_SCHEMA, "expected_community_authority": authority, "inputs": {}}
    files = {}
    for kind, (settings, reviewed) in checked.items():
        original = reviewed.test_readback["generation"]
        generation = test_authority if test_authority is not None else original
        body = (reviewed.candidate_bytes if generation == original
                else canonical({**reviewed.candidate, "test_community_authority": generation}))
        manifest["inputs"][kind] = {"candidate_sha256": digest(body), "test_job_id": settings["test_job_id"],
                                    "artifact_sha256": reviewed.artifact.zip_sha256,
                                    "manifest_sha256": reviewed.artifact.manifest_sha256,
                                    "test_authority": generation,
                                    "source_commit": reviewed.request["commit_sha"],
                                    "tools_commit": reviewed.approval["tools_commit"], "selection": settings["selection"]}
        files[f"{kind}-candidate.json"] = body
    payload = canonical(manifest)
    signer = Ed25519PrivateKey.from_private_bytes(private_owner_bytes(signer_path, 32))
    files[TRANSFER_FILE] = canonical({"manifest": manifest, "signature": signer.sign(payload).hex()})
    packet_id = digest(payload)
    packet = root / packet_id

    def verify_refresh():
        for settings, reviewed in checked.values():
            verify_refreshed_test_authority(settings, reviewed, test_authority)

    created = store_packet(packet, files, before_create=verify_refresh if test_authority is not None else None)
    return {"status": "transfer_staged", "created": created, "packet_id": packet_id, "packet": str(packet),
            "receipt_sha256": digest(files[TRANSFER_FILE]), "public_parent": authority, "scopes": sorted(checked)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--outbox", required=True, type=Path, help="private editorial state outbox")
    parser.add_argument("--locales", type=Path, help="owner settings for the signed article candidate")
    parser.add_argument("--covers", type=Path, help="owner settings for the signed Workshop candidate")
    parser.add_argument("--signer", type=Path, help="private Ed25519 key for a receiver-verifiable transfer")
    parser.add_argument("--test-authority", help="refresh the selected TEST readback for this exact serving authority")
    args = parser.parse_args()
    if args.test_authority is not None and args.signer is None:
        parser.error("--test-authority requires --signer")
    try:
        inputs = {kind: path for kind, path in (("locales", args.locales), ("covers", args.covers)) if path is not None}
        report = (stage_signed_transfer(args.outbox, inputs, args.signer, test_authority=args.test_authority)
                  if args.signer else stage(args.outbox, inputs))
    except Blocked as exc:
        parser.exit(1, f"{exc}\n")
    except (OSError, ValueError, TypeError, KeyError, RuntimeInputError, BadZipFile):
        parser.exit(1, "community_editorial_packet_input_invalid\n")
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
