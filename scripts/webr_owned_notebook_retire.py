"""Retire a local testgo copy after both production Notebook readers catch up."""

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from webr_owned_notebook_testgo import LOCALE_BASE, PREVIOUS_LOCALES, RETIRE, RETIRE_LOCALES, SCHEMA, canonical

STATUSES = {"pending_public_visibility", "published"}
WRITER = "/usr/local/sbin/webr-owned-notebook-testgo"


def load_publisher(path):
    spec = importlib.util.spec_from_file_location("deployed_editorial_notebook_publisher", path)
    publisher = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(publisher)
    return publisher


def retirement(repo, current, publisher, signer):
    slug = current["id"]
    blob = current["blob"]
    if not publisher.ID.fullmatch(slug) or not publisher.SHA.fullmatch(blob):
        raise ValueError("Notebook retirement identity differs")
    if int(publisher.git(repo, "cat-file", "-s", blob)) > publisher.MAX_BYTES:
        raise ValueError("Notebook retirement bundle size differs")
    source, record, published = publisher.load_bundle(publisher.git(repo, "cat-file", "blob", blob), slug)
    if source.get("schema") != publisher.OWNED_SCHEMA:
        return None
    active = publisher.OWNED_REQUESTS + slug + ".json"
    if json.loads(publisher.git(repo, "show", "refs/remotes/origin/main:" + active)) != source:
        raise ValueError("Notebook retirement differs from the current publication request")
    row = publisher.native_row(source, record, published)
    if row["uuid_share"] != current["uuid"]:
        raise ValueError("Notebook retirement UUID differs")
    if current["status"] != "published":
        visibility = publisher.public_visibility(row)
        if not all(all(checks.values()) for checks in visibility.values()):
            return None

    request = {"schema": "owned-publication.request.v1", "app": "webr", "job_type": "notebook.preview",
               "target_environment": "testgo", "run_key": source["published_at"], "repository": publisher.SOURCE,
               "commit_sha": source["commit"], "content_ids": [slug]}
    if hashlib.sha256(canonical(request)).hexdigest() != source["job_id"]:
        raise ValueError("Notebook retirement job digest differs")
    envelope = {"schema": RETIRE, "request": request, "job_id": source["job_id"],
                "artifact_sha256": source["archive_sha256"], "catalog": {"schema": SCHEMA, "entries": [record]}}
    if source.get("operation") == "locale_backfill":
        envelope.update({"schema": RETIRE_LOCALES, LOCALE_BASE: source[LOCALE_BASE],
                         PREVIOUS_LOCALES: source[PREVIOUS_LOCALES]})
    checked = subprocess.run(["/usr/bin/sudo", "-n", WRITER],
                             input=canonical({**envelope, "signature": signer.sign(canonical(envelope)).hex()}),
                             capture_output=True, timeout=95, check=True)
    result = json.loads(checked.stdout)
    if result.get("state") not in {"retired", "already_native"} or result.get("id") != slug:
        raise ValueError("Notebook retirement receipt differs")
    publisher.require_testgo(row)
    return {**result, "blob": blob}


def reconcile(state, repo, publisher, signer):
    if publisher.git(repo, "remote", "get-url", "origin").decode().strip() != f"git@github.com:{publisher.SOURCE}.git":
        raise ValueError("Notebook retirement repository differs")
    retired = state / "retired-overlays"
    retired.mkdir(mode=0o700, exist_ok=True)
    for receipt in sorted(state.glob("????-??-??-*.json")):
        existing = retired / receipt.name
        try:
            current = json.loads(receipt.read_bytes())
            if current.get("status") not in STATUSES or current.get("native_status") not in {"registered", "already_registered"}:
                continue
            if existing.is_file() and json.loads(existing.read_bytes()).get("blob") == current.get("blob"):
                continue
            result = retirement(repo, current, publisher, signer)
            if result:
                temporary = existing.with_suffix(".tmp")
                temporary.write_bytes(canonical(result) + b"\n")
                os.replace(temporary, existing)
                print(json.dumps(result, sort_keys=True), flush=True)
        except (OSError, KeyError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            print(json.dumps({"state": "retirement_pending", "id": receipt.stem,
                              "category": type(error).__name__}), flush=True)


def main():
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--state", required=True, type=Path)
    cli.add_argument("--repository", required=True, type=Path)
    cli.add_argument("--publisher", required=True, type=Path)
    cli.add_argument("--signer", required=True, type=Path)
    args = cli.parse_args()
    # Resolve the publisher's existing dependencies from its own pinned checkout.
    import sys
    sys.path.insert(0, str(args.publisher.parent))
    publisher = load_publisher(args.publisher)
    if args.signer.lstat().st_mode & 0o077:
        raise ValueError("Notebook retirement signer must be private")
    signer = Ed25519PrivateKey.from_private_bytes(args.signer.read_bytes())
    reconcile(args.state, args.repository, publisher, signer)


if __name__ == "__main__":
    main()
