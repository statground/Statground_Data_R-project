"""Prepare and queue one reviewed daily Notebook through the owner runner."""

import argparse
from datetime import datetime
import fcntl
from io import BytesIO
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile
from zoneinfo import ZoneInfo

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from owned_publication import (Blocked, Jobs, REQUEST_SCHEMA, canonical, digest, private_path,
                                signed_receipt, verify_receipt)
from owned_publication_workers import (deterministic_zip, exact_repo, materialize_artifact, notebook_input,
                                        stage_notebook, sync_dir, verify_notebook)
import publish_webr_editorial_notebook as publisher


SOURCE = "statground/web-r_contents"
KST = ZoneInfo("Asia/Seoul")
FEED = "verified-notebook-publication"
REQUESTS = "publication/owned-verified/notebooks/"
READY = "publication/verified/notebooks/"
MARKER = "publish-ready.json"
TEST_WRITER = "/usr/local/sbin/webr-owned-notebook-testgo"
TEST_LOCALE_STAGE = "webr.owned-notebook-testgo-stage-locales.v1"


def git(repo, *args, data=None, index=None):
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GIT_OPTIONAL_LOCKS": "0"}
    if index is not None:
        env["GIT_INDEX_FILE"] = str(index)
    try:
        return subprocess.run(["git", "-C", str(repo), *args], env=env, input=data,
                              capture_output=True, check=True, timeout=45).stdout
    except (OSError, subprocess.SubprocessError):
        raise Blocked("notebook_owner_git_unavailable") from None


def refs(repo, *patterns):
    return {ref: sha for sha, ref in (line.split() for line in
            git(repo, "ls-remote", "origin", *patterns).decode().splitlines())}


def discover(repo, now):
    now = now.astimezone(KST)
    day = now.date().isoformat()
    if (now.hour, now.minute) < (9, 30):
        return None
    prefix = "refs/heads/dot/notebook-" + day + "-"
    remote = refs(repo, prefix + "*", "refs/pull/*/head", "refs/pull/*/merge")
    candidates = []
    for ref, commit in remote.items():
        if not ref.startswith(prefix):
            continue
        slug = ref.removeprefix("refs/heads/dot/notebook-")
        if not publisher.ID.fullmatch(slug):
            raise Blocked("notebook_owner_slug_invalid")
        pulls = [part[2] for candidate, head in remote.items()
                 if (part := candidate.split("/"))[:2] == ["refs", "pull"]
                 and len(part) == 4 and part[3] == "head" and head == commit
                 and f"refs/pull/{part[2]}/merge" in remote]
        if len(pulls) != 1:
            continue
        private_ref = "refs/remotes/owner-notebook/" + slug
        git(repo, "fetch", "--no-tags", "--no-write-fetch-head", "origin", f"{ref}:{private_ref}")
        if git(repo, "rev-parse", private_ref).decode().strip() != commit:
            raise Blocked("notebook_owner_head_changed")
        exact_repo(repo, SOURCE, commit)
        path = f"notebooks/{day[:4]}/{slug}/{MARKER}"
        if not git(repo, "ls-tree", "--name-only", commit, "--", path):
            continue
        marker = json.loads(git(repo, "show", f"{commit}:{path}"))
        if marker != {"schema": "webr.owned-notebook-ready.v1", "id": slug,
                      "published_at": day + "T09:30:00+09:00"}:
            raise Blocked("notebook_owner_review_marker_invalid")
        candidates.append((int(pulls[0]), {
            "schema": REQUEST_SCHEMA, "app": "webr", "job_type": "notebook.preview",
            "target_environment": "testgo", "run_key": marker["published_at"],
            "repository": SOURCE, "commit_sha": commit, "content_ids": [slug],
            "idempotency_key": f"notebook:{slug}",
        }))
    if len(candidates) > 1:
        raise Blocked("notebook_owner_multiple_ready_posts")
    return candidates[0] if candidates else None


def discover_locale_backfill(repo, pr, slug):
    if pr < 1 or not publisher.ID.fullmatch(slug):
        raise Blocked("notebook_owner_locale_selection_invalid")
    pull = f"refs/pull/{pr}/head"
    commit = refs(repo, pull).get(pull)
    if not commit or not publisher.SHA.fullmatch(commit):
        raise Blocked("notebook_owner_head_changed")
    git(repo, "fetch", "--no-tags", "--no-write-fetch-head", "origin", pull)
    exact_repo(repo, SOURCE, commit)
    if refs(repo, pull).get(pull) != commit:
        raise Blocked("notebook_owner_head_changed")
    return {"schema": REQUEST_SCHEMA, "app": "webr", "job_type": "notebook.preview",
            "target_environment": "testgo", "run_key": slug[:10] + "T09:30:00+09:00",
            "repository": SOURCE, "commit_sha": commit, "content_ids": [slug],
            "idempotency_key": f"notebook-locales:{digest(canonical([slug, commit]))}"}


def public_backfill_base(row):
    if not publisher.notebook_sitemap_languages(row):
        raise Blocked("notebook_owner_locale_editions_missing")
    base = publisher.notebook_source_sha256(row)
    expected_meta = json.loads(row["data_meta"])
    expected_meta.pop("editorial_locales")
    revisions = set()
    for host in publisher.PUBLIC_ORIGINS:
        response = json.loads(publisher.public_response(host + "/webr/ajax_get_notebook_data/", {
            "notebook_id": row["uuid_share"], "source_only": "true",
        }))
        item = response.get("item", {})
        metadata = {k: v for k, v in item.get("data_meta", {}).items() if k != "editorial_locales"}
        if (response.get("ok") is not True or response.get("can_edit") is not False
                or item.get("uuid_share") != row["uuid_share"] or metadata != expected_meta
                or publisher.notebook_source_sha256(item) != base):
            raise Blocked("notebook_owner_locale_original_changed")
        revisions.add(publisher.notebook_locales_sha256(item))
    if len(revisions) != 1:
        raise Blocked("notebook_owner_locale_public_readers_disagree")
    return {publisher.LOCALE_BASE: base, publisher.PREVIOUS_LOCALES: revisions.pop()}


def testgo_stage(key, job, catalog, artifact, *, locale_base=None):
    body = {"schema": "webr.owned-notebook-testgo-stage.v1", "request": job["request"],
            "job_id": job["job_id"], "artifact_sha256": artifact.zip_sha256, "catalog": json.loads(catalog)}
    if locale_base is not None:
        body.update({"schema": TEST_LOCALE_STAGE, **locale_base})
    signature = key.sign(canonical(body)).hex()
    try:
        subprocess.run(["sudo", "-n", TEST_WRITER], input=canonical({**body, "signature": signature}),
                       capture_output=True, timeout=140, check=True)
    except (OSError, subprocess.SubprocessError):
        raise Blocked("notebook_owner_testgo_stage_failed") from None


def publication_input(key, pr, job, receipt, artifact, *, locale_base=None):
    body = job["request"]
    proof = receipt["evidence"]["test_readback"]
    slug, = body["content_ids"]
    request = {"schema": "webr.owned-notebook.v1", "id": slug, "pr": pr, "commit": body["commit_sha"],
               "archive_sha256": artifact.zip_sha256, "manifest_sha256": artifact.manifest_sha256,
               "document_sha256": artifact.evidence()["document_sha256"],
               "job_id": job["job_id"], "published_at": body["run_key"]}
    if locale_base is not None:
        request.update({"operation": publisher.LOCALE_OPERATION, **locale_base})
    signed = {"schema": "webr.owned-notebook-testgo-proof.v1", "request": request,
              "scope": proof["scope"], "url": proof["url"], "checks": proof["checks"],
              "test_receipt_sha256": digest(canonical(receipt)), "verified_at": receipt["observed_at"]}
    signed["signature"] = key.sign(publisher.encode(signed).encode()).hex()
    files = artifact.files()
    row, _ = notebook_input(body, artifact)
    if proof["url"] != publisher.TESTGO + "/webr/notebook/view/" + row["uuid"] + "/":
        raise Blocked("notebook_owner_testgo_identity")
    return request, deterministic_zip(slug, {
        "request.json": canonical(request),
        "compiled.json": files["input.json"],
        "notebook-document.json": canonical(json.loads(files["testgo-catalog.json"])["entries"][0]),
        "owned-manifest.json": (artifact.directory / "manifest.json").read_bytes(),
        "preview.zip": (artifact.directory / "artifact.zip").read_bytes(),
        "owned-testgo-proof.json": publisher.encode(signed).encode(),
    })


def commit_file(repo, base, path, data, index, message):
    git(repo, "read-tree", base, index=index)
    blob = git(repo, "hash-object", "-w", "--stdin", data=data).decode().strip()
    git(repo, "update-index", "--add", "--cacheinfo", f"100644,{blob},{path}", index=index)
    tree = git(repo, "write-tree", index=index).decode().strip()
    return git(repo, "commit-tree", tree, "-p", base, "-m", message).decode().strip()


def queue_publication(repo, request, bundle):
    main, feed = "refs/heads/main", f"refs/heads/{FEED}"
    pull = f"refs/pull/{request['pr']}/head"
    upstream = refs(repo, main, feed, pull)
    if upstream.get(pull) != request["commit"] or main not in upstream or feed not in upstream:
        raise Blocked("notebook_owner_head_changed")
    git(repo, "fetch", "--no-tags", "origin", main, feed)
    slug = request["id"]
    request_path, feed_path = REQUESTS + slug + ".json", READY + slug + ".zip"
    backfill = request.get("operation") == publisher.LOCALE_OPERATION
    if backfill:
        verified_request, candidate, _ = publisher.load_bundle(bundle, slug)
        if verified_request != request or publisher.notebook_source_sha256(candidate) != request[publisher.LOCALE_BASE]:
            raise Blocked("notebook_owner_locale_queue_source")
    current_present = git(repo, "ls-tree", "--name-only", upstream[main], "--", request_path)
    feed_present = git(repo, "ls-tree", "--name-only", upstream[feed], "--", feed_path)
    if feed_present:
        published = git(repo, "show", f"{upstream[feed]}:{feed_path}")
        if current_present:
            current = json.loads(git(repo, "show", f"{upstream[main]}:{request_path}"))
            with ZipFile(BytesIO(published)) as archive:
                preview = archive.read(slug + "/preview.zip")
            if current == request and digest(preview) == request["archive_sha256"]:
                return "already_queued"
        if not backfill:
            raise Blocked("notebook_owner_queue_conflict")
        previous, document, _ = publisher.load_bundle(published, slug)
        previous_prefix = REQUESTS if previous["schema"] in publisher.OWNED_SCHEMAS else publisher.REQUESTS
        approved = json.loads(git(repo, "show", f"{upstream[main]}:{previous_prefix}{slug}.json"))
        if (approved != previous or (current_present and previous_prefix != REQUESTS)
                or publisher.notebook_source_sha256(document) != request[publisher.LOCALE_BASE]
                or publisher.notebook_locales_sha256(document) != request[publisher.PREVIOUS_LOCALES]):
            raise Blocked("notebook_owner_locale_queue_source")
    elif current_present:
        raise Blocked("notebook_owner_queue_conflict")
    day_prefix = request["published_at"][:10] + "-"
    if not backfill and any(Path(p).name.startswith(day_prefix) for p in
                            git(repo, "ls-tree", "-r", "--name-only", upstream[main], "--",
                                REQUESTS, publisher.REQUESTS).decode().splitlines()):
        raise Blocked("notebook_owner_daily_slot_already_queued")
    with TemporaryDirectory() as directory:
        entries = [(main, request_path, canonical(request) + b"\n"), (feed, feed_path, bundle)]
        description = f"Queue the verified Notebook locales for {slug}" if backfill else f"Queue the verified Notebook for {day_prefix[:-1]}"
        commits = [commit_file(repo, upstream[ref], path, data, Path(directory) / str(i), description)
                   for i, (ref, path, data) in enumerate(entries)]
        git(repo, "push", "--atomic", "origin",
            *(f"{commit}:{ref}" for (ref, _, _), commit in zip(entries, commits, strict=True)))
    return "queued"


def save_intent(path, record):
    with TemporaryDirectory(dir=path.parent) as temporary:
        staging = Path(temporary) / "intent.json"
        with os.fdopen(os.open(staging, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as out:
            out.write(canonical(record))
            out.flush()
            os.fsync(out.fileno())
        os.replace(staging, path)
        sync_dir(path.parent)


def process(state, config, signer, pr, body, *, locale_backfill=False):
    repo = Path(config["repository_path"])
    pull = f"refs/pull/{pr}/head"
    if refs(repo, pull).get(pull) != body["commit_sha"]:
        raise Blocked("notebook_owner_head_changed")
    jobs = Jobs(state)
    job, _created = jobs.submit(body)
    lock = jobs.lock(job["job_id"])
    if lock is None:
        return {"state": "busy", "job_id": job["job_id"]}
    with lock:
        job = jobs.get(job["job_id"])
        if job["checkpoint"] == "queued":
            job = jobs.advance(job, "running")
        receipt_key = bytes.fromhex(config["receipt_key"])
        artifact = materialize_artifact(jobs, job, config)
        evidence = artifact.evidence()
        if job["checkpoint"] == "running":
            job = jobs.advance(job, "validated", signed_receipt(receipt_key, job, "validated", evidence))
        checked = verify_receipt(receipt_key, job["receipt"])
        if any(checked["evidence"].get(k) != evidence[k] for k in ("artifact_sha256", "manifest_sha256")):
            raise Blocked("notebook_owner_receipt_digest_changed")
        locale_base = None
        if locale_backfill:
            if job["checkpoint"] == "validated":
                bases = state / "locale-backfill"
                bases.mkdir(mode=0o700, exist_ok=True)
                base_path = bases / (job["job_id"] + ".json")
                if not base_path.exists():
                    row, _ = notebook_input(body, artifact)
                    save_intent(base_path, public_backfill_base(row))
                locale_base = json.loads(private_path(base_path).read_bytes())
            else:
                locale_base = checked["evidence"].get("locale_backfill")
            if (not isinstance(locale_base, dict)
                    or set(locale_base) != {publisher.LOCALE_BASE, publisher.PREVIOUS_LOCALES}
                    or not all(isinstance(value, str) and publisher.SHA256.fullmatch(value) for value in locale_base.values())):
                raise Blocked("notebook_owner_locale_parent_receipt_missing")
        if job["checkpoint"] == "validated":
            staged = stage_notebook(jobs, receipt_key, job)
            testgo_stage(signer, job, private_path(Path(staged["catalog"])).read_bytes(), artifact,
                         locale_base=locale_base)
            readback = verify_notebook(body, config, artifact, locale_backfill=locale_backfill)
            evidence["test_readback"] = {**readback, "scope": "live-test"}
            if locale_base:
                evidence["locale_backfill"] = locale_base
            job = jobs.advance(job, "test_verified", signed_receipt(receipt_key, job, "test_verified", evidence))
        verify_receipt(receipt_key, job["receipt"])
        request, bundle = publication_input(signer, pr, job, job["receipt"], artifact, locale_base=locale_base)
        result = queue_publication(repo, request, bundle)
        return {"state": result, "id": request["id"], "job_id": request["job_id"]}


def run(state, config, signer, now):
    repo = Path(config["repository_path"])
    if git(repo, "remote", "get-url", "origin").decode().strip() != f"git@github.com:{SOURCE}.git":
        raise Blocked("notebook_owner_repository_mismatch")
    intents = state / "intents"
    intents.mkdir(mode=0o700, exist_ok=True)
    today = intents / (now.astimezone(KST).date().isoformat() + ".json")
    if not today.exists():
        selected = discover(repo, now)
        if selected is not None:
            pr, request = selected
            save_intent(today, {"pr": pr, "request": request})
    for path in sorted(intents.glob("????-??-??.json")):
        intent = json.loads(private_path(path).read_bytes())
        if "queued" in intent:
            continue
        result = process(state, config, signer, intent["pr"], intent["request"])
        if result["state"] in {"queued", "already_queued"}:
            save_intent(path, {**intent, "queued": result})
        return result
    return {"state": "nothing_due"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--signer", required=True, type=Path)
    parser.add_argument("--locale-backfill-pr", type=int)
    parser.add_argument("--notebook-id")
    args = parser.parse_args()
    if (args.locale_backfill_pr is None) != (args.notebook_id is None):
        parser.error("--locale-backfill-pr and --notebook-id must be used together")
    os.umask(0o077)
    args.state.mkdir(parents=True, mode=0o700, exist_ok=True)
    private_path(args.state, directory=True)
    try:
        config = json.loads(private_path(args.config).read_bytes())
        signer = Ed25519PrivateKey.from_private_bytes(private_path(args.signer).read_bytes())
        with (args.state / "daily.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if args.locale_backfill_pr is None:
                result = run(args.state, config, signer, datetime.now(KST))
            else:
                repo = Path(config["repository_path"])
                body = discover_locale_backfill(repo, args.locale_backfill_pr, args.notebook_id)
                result = process(args.state, config, signer, args.locale_backfill_pr, body, locale_backfill=True)
            print(publisher.encode(result))
    except BlockingIOError:
        print('{"state":"busy"}')
    except (Blocked, OSError, KeyError, TypeError, ValueError, BadZipFile) as error:
        category = str(error) if isinstance(error, Blocked) else "notebook_owner_configuration_invalid"
        print(publisher.encode({"state": "blocked", "reason": category}))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
