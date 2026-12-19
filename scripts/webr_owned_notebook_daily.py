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
REVIEW_HOLDS = frozenset({"notebook_owner_locale_editions_missing", "notebook_owner_head_changed"})
TEST_WRITER_REFUSALS = frozenset({
    b"testgo_reader_binding_changed",
    b"testgo_reader_lookup_failed",
    b"testgo_reader_not_ready",
    b"testgo_reader_restarted",
    b"testgo_reader_readback_timeout",
})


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


def testgo_stage(key, job, catalog, artifact):
    body = {"schema": "webr.owned-notebook-testgo-stage.v1", "request": job["request"],
            "job_id": job["job_id"], "artifact_sha256": artifact.zip_sha256, "catalog": json.loads(catalog)}
    signature = key.sign(canonical(body)).hex()
    try:
        subprocess.run(["sudo", "-n", TEST_WRITER], input=canonical({**body, "signature": signature}),
                       capture_output=True, timeout=140, check=True)
    except subprocess.TimeoutExpired:
        raise Blocked("notebook_owner_testgo_writer_timeout") from None
    except subprocess.CalledProcessError as exc:
        # Child output may contain private paths or request details. Expose only a fixed refusal code.
        last_line = (exc.stderr or b"").rstrip().rpartition(b"\n")[-1]
        if last_line in TEST_WRITER_REFUSALS:
            raise Blocked("notebook_owner_" + last_line.decode("ascii")) from None
        raise Blocked("notebook_owner_testgo_stage_failed") from None
    except OSError:
        raise Blocked("notebook_owner_testgo_stage_failed") from None


def publication_input(key, pr, job, receipt, artifact):
    body = job["request"]
    proof = receipt["evidence"]["test_readback"]
    slug, = body["content_ids"]
    request = {"schema": "webr.owned-notebook.v1", "id": slug, "pr": pr, "commit": body["commit_sha"],
               "archive_sha256": artifact.zip_sha256, "manifest_sha256": artifact.manifest_sha256,
               "document_sha256": artifact.evidence()["document_sha256"],
               "job_id": job["job_id"], "published_at": body["run_key"]}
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
    paths = [request_path, feed_path]
    if any(git(repo, "ls-tree", "--name-only", upstream[ref], "--", path)
           for ref, path in zip((main, feed), paths, strict=True)):
        current = json.loads(git(repo, "show", f"{upstream[main]}:{request_path}"))
        published = git(repo, "show", f"{upstream[feed]}:{feed_path}")
        with ZipFile(BytesIO(published)) as archive:
            preview = archive.read(slug + "/preview.zip")
        if current != request or digest(preview) != request["archive_sha256"]:
            raise Blocked("notebook_owner_queue_conflict")
        return "already_queued"
    day_prefix = request["published_at"][:10] + "-"
    if any(Path(p).name.startswith(day_prefix) for p in
           git(repo, "ls-tree", "-r", "--name-only", upstream[main], "--", REQUESTS,
               "publication/testgo/notebooks/").decode().splitlines()):
        raise Blocked("notebook_owner_daily_slot_already_queued")
    with TemporaryDirectory() as directory:
        entries = [(main, request_path, canonical(request) + b"\n"), (feed, feed_path, bundle)]
        commits = [commit_file(repo, upstream[ref], path, data, Path(directory) / str(i),
                               f"Queue the verified Notebook for {day_prefix[:-1]}")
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


def process(state, config, signer, pr, body):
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
        artifact = materialize_artifact(jobs, job, {**config, "require_notebook_locales": True})
        evidence = artifact.evidence()
        if job["checkpoint"] == "running":
            job = jobs.advance(job, "validated", signed_receipt(receipt_key, job, "validated", evidence))
        checked = verify_receipt(receipt_key, job["receipt"])
        if any(checked["evidence"].get(k) != evidence[k] for k in ("artifact_sha256", "manifest_sha256")):
            raise Blocked("notebook_owner_receipt_digest_changed")
        if job["checkpoint"] == "validated":
            staged = stage_notebook(jobs, receipt_key, job)
            testgo_stage(signer, job, private_path(Path(staged["catalog"])).read_bytes(), artifact)
            readback = verify_notebook(body, config, artifact)
            evidence["test_readback"] = {**readback, "scope": "live-test"}
            job = jobs.advance(job, "test_verified", signed_receipt(receipt_key, job, "test_verified", evidence))
        verify_receipt(receipt_key, job["receipt"])
        request, bundle = publication_input(signer, pr, job, job["receipt"], artifact)
        result = queue_publication(repo, request, bundle)
        return {"state": result, "id": request["id"], "job_id": request["job_id"]}


def supersede_incomplete_intent(repo, intent):
    """Find the reviewed continuation of a manuscript held before TEST."""
    request = intent["request"]
    pr = intent["pr"]
    pull = f"refs/pull/{pr}/head"
    head = refs(repo, pull).get(pull)
    if not head or head == request["commit_sha"]:
        return None
    selected = discover(repo, datetime.fromisoformat(request["run_key"]))
    if selected is None or selected[0] != pr:
        return None
    candidate = selected[1]
    if (candidate["commit_sha"] != head or candidate["content_ids"] != request["content_ids"]
            or candidate["run_key"] != request["run_key"]):
        return None
    # The registered owner branch is fast-forwarded by discover. Explicitly
    # preserve the original manuscript ancestry and create a new review job.
    if git(repo, "merge-base", request["commit_sha"], head).decode().strip() != request["commit_sha"]:
        return None
    return {"pr": pr, "request": {**candidate, "idempotency_key": candidate["idempotency_key"] + ":" + head},
            "supersedes": request["commit_sha"]}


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
    held = []
    for path in sorted(intents.glob("????-??-??.json")):
        intent = json.loads(private_path(path).read_bytes())
        if "queued" in intent:
            continue
        request = intent["request"]
        pinned_hold = {"reason": "notebook_owner_locale_editions_missing", "commit_sha": request["commit_sha"]}
        if intent.get("review_hold") == pinned_hold:
            revision = supersede_incomplete_intent(repo, intent)
            if revision is None:
                held.append({"pr": intent["pr"], **pinned_hold})
                continue
            save_intent(path, revision)
            intent, request = revision, revision["request"]
            pinned_hold = {**pinned_hold, "commit_sha": request["commit_sha"]}
        try:
            result = process(state, config, signer, intent["pr"], request)
        except Blocked as error:
            reason = str(error)
            if reason not in REVIEW_HOLDS:
                raise
            if reason == pinned_hold["reason"]:
                save_intent(path, {**intent, "review_hold": pinned_hold})
            held.append({"pr": intent["pr"], "reason": reason, "commit_sha": request["commit_sha"]})
            continue
        if result["state"] in {"queued", "already_queued"}:
            save_intent(path, {**intent, "queued": result})
        return {**result, "review_holds": held} if held else result
    if held:
        return {"state": "review_pending", "review_holds": held}
    return {"state": "nothing_due"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--signer", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    args.state.mkdir(parents=True, mode=0o700, exist_ok=True)
    private_path(args.state, directory=True)
    try:
        config = json.loads(private_path(args.config).read_bytes())
        signer = Ed25519PrivateKey.from_private_bytes(private_path(args.signer).read_bytes())
        with (args.state / "daily.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            print(publisher.encode(run(args.state, config, signer, datetime.now(KST))))
    except BlockingIOError:
        print('{"state":"busy"}')
    except (Blocked, OSError, KeyError, TypeError, ValueError, BadZipFile) as error:
        category = str(error) if isinstance(error, Blocked) else "notebook_owner_configuration_invalid"
        print(publisher.encode({"state": "blocked", "reason": category}))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
