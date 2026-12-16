"""Discover Dot's R Community review requests and run the owner review worker."""

import argparse
from contextlib import closing
from datetime import date, datetime
import fcntl
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

from owned_publication import (Blocked, Jobs, REQUEST_SCHEMA, canonical, digest, normalize, private_path,
                               strict_json, verify_receipt)
from owned_publication_workers import (Worker, command, community_review_inputs, exact_repo,
                                       exact_repo_origin, git, source_file, verify_community)
from qualify_webr_community_locales import receipt_artifact


REPOSITORY = "statground/web-r_contents"
BRANCH = re.compile(r"refs/heads/dot/r-community[-/](\d{4}-\d{2}-\d{2})(?:-[a-z0-9]+)*")
PULL = re.compile(r"refs/pull/([1-9]\d*)/head")
MANUSCRIPT = re.compile(r"r-community/posts/([a-f0-9-]{36})/(?:entry\.json|body\.md|locales\.json)")
COVER = re.compile(r"r-community/workshop-artwork/([a-z0-9][a-z0-9-]{0,119})/cover\.(?:json|webp)")
SHA = re.compile(r"[a-f0-9]{40}")
SSH = "core.sshCommand=/usr/bin/ssh -o BatchMode=yes -o StrictHostKeyChecking=yes"
MAIN = "refs/heads/main"
SELECTION = re.compile(r"r-community/queue/\d{4}-\d{2}-\d{2}-test-publication-selection\.json")


def remote_revisions(repo):
    exact_repo_origin(repo, REPOSITORY)
    refs = git(repo, "-c", SSH, "ls-remote", "--refs", "origin", MAIN,
               "refs/heads/dot/r-community-*", "refs/heads/dot/r-community/*", "refs/pull/*/head")
    result = {}
    for line in refs.decode("ascii").splitlines():
        revision, ref = line.split("\t")
        if not SHA.fullmatch(revision) or ref in result:
            raise Blocked("community_discovery_refs")
        result[ref] = revision
    if MAIN not in result:
        raise Blocked("community_discovery_main")
    return result


def discover(refs, today):
    pulls = {}
    for ref, revision in refs.items():
        match = PULL.fullmatch(ref)
        if match:
            pulls.setdefault(revision, []).append(int(match[1]))
    requests = {}
    for ref, revision in refs.items():
        match = BRANCH.fullmatch(ref)
        if not match or revision not in pulls:
            continue
        try:
            slot = date.fromisoformat(match[1])
        except ValueError:
            continue
        if slot <= today:
            requests[revision] = min(requests.get(revision, slot), slot)
    for slot, revision in sorted(((slot, revision) for revision, slot in requests.items()), reverse=True):
        yield slot, revision, sorted(pulls[revision])


def fetch(repo, ref, revision):
    fd = os.open(repo / "owned-review-fetch.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            exact_repo(repo, REPOSITORY, revision)
        except Blocked:
            git(repo, "-c", SSH, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head",
                "--no-auto-maintenance", "origin", ref)
            exact_repo(repo, REPOSITORY, revision)
        git(repo, "update-ref", f"refs/owned-review/sources/{revision}", revision)


def review_ids(repo, base, revision):
    paths = git(repo, "diff", "--name-only", "--no-renames", "--diff-filter=AM", "-z",
                f"{base}...{revision}", "--", "r-community/posts/", "r-community/workshop-artwork/")
    articles, covers = set(), set()
    for path in paths.decode("utf-8").split("\0"):
        article, cover = MANUSCRIPT.fullmatch(path), COVER.fullmatch(path)
        if article:
            articles.add(article[1])
        if cover:
            covers.add(cover[1])
    return sorted(articles | covers), sorted(covers)


def saved_review_ids(jobs, revisions):
    # Use the already admitted request and its original slot when the PR is
    # re-listed under a different date or its merge base changes.
    result = {}
    with closing(jobs.connect()) as db:
        for row in db.execute("SELECT key,job_id FROM request_keys WHERE key GLOB 'community-review:*'"):
            revision = row["key"].rsplit(":", 1)[-1]
            if revision in revisions:
                result.setdefault(revision, set()).add(row["job_id"])
    return result


def saved_review(jobs, revision, job_ids):
    if len(job_ids) > 1:
        raise Blocked("community_review_receipt_conflict")
    if not job_ids:
        return None
    job = jobs.get(next(iter(job_ids)))
    request = job["request"] if job is not None else None
    if (not isinstance(request, dict) or
            (request.get("app"), request.get("job_type"), request.get("target_environment"),
             request.get("repository"), request.get("commit_sha"))
            != ("webr", "community.review", "testgo", REPOSITORY, revision)
            or digest(canonical(request)) != job["job_id"]):
        raise Blocked("community_review_saved_request_invalid")
    key = f"community-review:{str(request.get('run_key', ''))[:10]}:{revision}"
    normalize({**request, "idempotency_key": key})
    return job


def latest_testgo_selection(repo, base):
    paths = git(repo, "ls-tree", "-r", "--name-only", "-z", base, "--", "r-community/queue/")
    selections = sorted(path for path in paths.decode("utf-8").split("\0") if SELECTION.fullmatch(path))
    if not selections:
        return None
    return selections[-1], source_file(repo, base, selections[-1])


def check_testgo(repo, base, tools_commit, selection, selected):
    covers = json.loads(selected)["existing_workshop_cover_ids"]
    with TemporaryDirectory() as temp:
        scratch = Path(temp)
        tools = community_review_inputs(repo, base, tools_commit, scratch,
                                        ("prepare.py", "inventory.py", "verify_testgo.py"), covers)
        manifest = scratch / "selection.json"
        manifest.write_bytes(selected)
        try:
            proof = json.loads(command([sys.executable, "-EsB", str(tools / "verify_testgo.py"), str(manifest)],
                                       timeout=150))
        except Blocked:
            raise Blocked("community_testgo_readback") from None
    print(json.dumps({"state": "test_verified", "source_commit": base, "selection": selection,
                      "articles": len(proof["verified_community_uuids"]), "covers": len(proof["verified_cover_ids"]),
                      "held": len(proof["held_uuids"]), "community_authority": proof["community_authority"]}))
    return 0


def signed_testgo_receipts(state, key):
    try:
        database = private_path(state / "jobs.sqlite3")
    except FileNotFoundError:
        return []
    try:
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=8)) as db:
            rows = db.execute(
                "SELECT k.key, j.id, j.receipt FROM request_keys AS k "
                "JOIN jobs AS j ON k.job_id = j.id "
                "WHERE k.key GLOB 'community:testgo:*' AND j.state = 'test_verified' "
                "ORDER BY j.updated_at DESC, j.id"
            ).fetchall()
    except sqlite3.Error:
        raise Blocked("community_testgo_receipt_lookup") from None
    receipts = []
    for binding, job_id, raw in rows:
        receipt = verify_receipt(key, strict_json(raw))
        request = receipt["request"]
        readback = receipt["evidence"]["test_readback"]
        if (receipt["job_id"] != job_id or receipt["stage"] != "test_verified"
                or (request["app"], request["job_type"], request["target_environment"], request["repository"])
                != ("webr", "community.review", "testgo", REPOSITORY)
                or binding != "community:testgo:" + request["commit_sha"]
                or readback["scope"] != "live-test" or not re.fullmatch(r"[a-f0-9]{64}", readback["generation"])):
            raise Blocked("community_testgo_saved_receipt")
        receipts.append(receipt)
    return receipts


def current_testgo_authority(repo, tools_commit):
    with TemporaryDirectory() as temp:
        scratch = Path(temp)
        (scratch / "inventory.py").write_bytes(source_file(repo, tools_commit, "r-community/tools/inventory.py"))
        script = (
            "from inventory import list_page\n"
            "print(list_page(1)[0])\n"
        )
        try:
            generation = command([sys.executable, "-EsB", "-c", script], cwd=scratch, timeout=35).decode().strip()
        except Blocked:
            raise Blocked("community_testgo_current_authority") from None
    if not re.fullmatch(r"[a-f0-9]{64}", generation):
        raise Blocked("community_testgo_current_authority")
    return generation


def verify_saved_testgo(repo, archive_root, request, receipt, artifact):
    approval = {"repository_path": str(repo), "archive_root": str(archive_root),
                "tools_commit": artifact.manifest["runtime"]["controller_commit"]}
    readback = verify_community(request, approval, artifact)
    if {**readback, "scope": "live-test"} != receipt["evidence"]["test_readback"]:
        raise Blocked("community_testgo_previous_readback_changed")
    return readback


def check_active_testgo(repo, tools_commit, state, key, archive_root):
    receipts = signed_testgo_receipts(state, key)
    if not receipts:
        return False
    authority = current_testgo_authority(repo, tools_commit)
    checked = False
    for receipt in receipts:
        if receipt["evidence"]["test_readback"]["generation"] != authority:
            continue
        job_id = receipt["job_id"]
        current, artifact = receipt_artifact(state, key, job_id, {"test_verified"})
        if current != receipt:
            raise Blocked("community_testgo_saved_receipt_changed")
        request = receipt["request"]
        exact_repo(repo, REPOSITORY, request["commit_sha"])
        verify_saved_testgo(repo, archive_root, request, receipt, artifact)
        print(json.dumps({"state": "test_verified", "source_commit": request["commit_sha"],
                          "job_id": job_id, "created": False, "community_authority": authority}))
        checked = True
    return checked


def record_testgo(repo, base, tools_commit, selection_path, selection, state, key, archive_root):
    proof = selection["owner_review"]
    review, artifact = receipt_artifact(state, key, proof["job_id"], {"validated", "test_verified"})
    reviewed = review["request"]
    if (proof["commit_sha"] != reviewed["commit_sha"] or proof["commit_sha"] != selection["review_commit"]
            or artifact.zip_sha256 != proof["artifact_sha256"]
            or selection["review_artifact_id"] != "owner:" + proof["job_id"]):
        raise Blocked("community_testgo_review_receipt_mismatch")

    articles = selection["community_uuids"]
    covers = selection["existing_workshop_cover_ids"]
    ids = sorted(articles + covers)
    if (not ids or len(ids) != len(set(ids)) or not set(ids).issubset(reviewed["content_ids"])
            or any(not MANUSCRIPT.fullmatch(f"r-community/posts/{uid}/entry.json") for uid in articles)
            or any(not COVER.fullmatch(f"r-community/workshop-artwork/{slug}/cover.json") for slug in covers)):
        raise Blocked("community_testgo_review_selection_mismatch")
    paths = [f"r-community/posts/{uid}/" for uid in articles]
    paths += [f"r-community/workshop-artwork/{slug}/" for slug in covers]

    # A later unrelated main commit must not create a new job for the same selection.
    revision = git(repo, "log", "-1", "--first-parent", "--format=%H", base, "--", selection_path).decode().strip()
    if not SHA.fullmatch(revision):
        raise Blocked("community_testgo_selection_revision")
    git(repo, "merge-base", "--is-ancestor", reviewed["commit_sha"], revision)
    if (strict_json(source_file(repo, revision, selection_path)) != selection
            or git(repo, "diff", "--name-only", reviewed["commit_sha"], revision, "--", *paths)
            or git(repo, "diff", "--name-only", revision, base, "--", *paths)):
        raise Blocked("community_testgo_selection_changed")

    request = {"schema": REQUEST_SCHEMA, "app": "webr", "job_type": "community.review",
               "target_environment": "testgo", "run_key": reviewed["run_key"], "repository": REPOSITORY,
               "commit_sha": revision, "content_ids": ids, "idempotency_key": "community:testgo:" + revision}
    approval = {**request, "repository_path": str(repo), "tools_commit": tools_commit,
                "selection_path": selection_path, "selection_commit": revision, "archive_root": str(archive_root)}
    jobs = Jobs(state)
    job, created = jobs.submit(request)
    if job["state"] == "test_verified":
        receipt, verified_artifact = receipt_artifact(state, key, job["job_id"], {"test_verified"})
        readback = verify_saved_testgo(repo, archive_root, request, receipt, verified_artifact)
    else:
        job = Worker(jobs, {"webr": key}, [approval]).run(job["job_id"], retry=True)
        if job is None:
            return 0  # The identical owner job is already running.
        if job["state"] != "test_verified":
            raise Blocked(job["reason"] or "community_testgo_receipt_missing")
        receipt = verify_receipt(key, job["receipt"])
        readback = receipt["evidence"]["test_readback"]
    print(json.dumps({"state": "test_verified", "source_commit": revision, "selection": selection_path,
                      "job_id": job["job_id"], "created": created, "articles": len(articles), "covers": len(covers),
                      "community_authority": readback["generation"]}))
    return 0


def run(options):
    if not SHA.fullmatch(options.tools_commit):
        raise Blocked("community_review_config")
    if options.testgo_readback:
        base = remote_revisions(options.repo)[MAIN]
        fetch(options.repo, MAIN, base)
        exact_repo(options.repo, REPOSITORY, options.tools_commit)
        registered = latest_testgo_selection(options.repo, base)
        selection = strict_json(registered[1]) if registered else {}
        if "owner_review" in selection and options.archive_root is None:
            raise Blocked("community_testgo_archive_root_missing")
        if options.archive_root is not None:
            key = private_path(options.receipt_key).read_bytes()
            if len(key) != 32:
                raise Blocked("community_review_config")
            if "owner_review" in selection:
                return record_testgo(options.repo, base, options.tools_commit, registered[0], selection,
                                     options.state, key, options.archive_root)
            if check_active_testgo(options.repo, options.tools_commit, options.state, key, options.archive_root):
                return 0
        if not registered:
            raise Blocked("community_testgo_selection_missing")
        return check_testgo(options.repo, base, options.tools_commit, *registered)

    key = private_path(options.receipt_key).read_bytes()
    if len(key) != 32:
        raise Blocked("community_review_config")
    jobs = Jobs(options.state)
    lock = jobs.lock("community-review-discovery")
    if lock is None:
        return 0
    with lock:
        refs = remote_revisions(options.repo)
        base = refs[MAIN]
        exact_repo(options.repo, REPOSITORY, options.tools_commit)
        base_fetched = False
        started = 0
        failed = False
        discovered = list(discover(refs, datetime.now(ZoneInfo("Asia/Seoul")).date()))
        saved = saved_review_ids(jobs, {revision for _, revision, _ in discovered})
        for slot, revision, pulls in discovered:
            try:
                job = saved_review(jobs, revision, saved.get(revision, ()))
                created = False
                if job is None or job["state"] in {"queued", "running"}:
                    if not base_fetched:
                        fetch(options.repo, MAIN, base)
                        base_fetched = True
                    fetch(options.repo, f"refs/pull/{pulls[-1]}/head", revision)
                    ids, covers = review_ids(options.repo, base, revision)
                    if job is None:
                        if not ids:
                            continue
                        request = {"schema": REQUEST_SCHEMA, "app": "webr", "job_type": "community.review",
                                   "target_environment": "testgo", "run_key": f"{slot}T18:30:00+09:00",
                                   "repository": REPOSITORY, "commit_sha": revision, "content_ids": ids,
                                   "idempotency_key": f"community-review:{slot}:{revision}"}
                        job, created = jobs.submit(request)
                    elif job["request"]["content_ids"] != ids:
                        raise Blocked("community_review_membership_changed")
                result = job
                if job["state"] == "validated":
                    receipt = verify_receipt(key, job["receipt"])
                    if (receipt["job_id"] != job["job_id"] or receipt["request"] != job["request"]
                            or receipt["stage"] != "validated" or receipt["evidence"].get("review_only") is not True):
                        raise Blocked("community_review_receipt_mismatch")
                elif job["state"] in {"queued", "running"}:
                    approval = {**job["request"], "repository_path": str(options.repo),
                                "tools_commit": options.tools_commit, "review_cover_ids": covers}
                    result = Worker(jobs, {"webr": key}, [approval]).run(job["job_id"])
                    if result is None:
                        continue
                    started += 1
                elif job["state"] not in {"blocked", "failed"}:
                    raise Blocked("community_review_saved_request_invalid")
                print(json.dumps({"pull_requests": pulls, "commit_sha": revision, "created": created,
                                  "job_id": job["job_id"], "state": result["state"], "reason": result["reason"]}))
                failed |= result["state"] in {"failed", "blocked"}
                if started >= 3:
                    break
            except (Blocked, OSError, ValueError) as error:
                reason = str(error) if isinstance(error, Blocked) else ""
                if reason not in {"community_review_receipt_conflict", "community_review_saved_request_invalid",
                                   "community_review_membership_changed", "community_review_receipt_mismatch"}:
                    reason = "community_review_source_or_receipt"
                print(json.dumps({"pull_requests": pulls, "commit_sha": revision, "state": "blocked",
                                  "reason": reason}))
                failed = True
        return int(failed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--receipt-key", required=True, type=Path)
    parser.add_argument("--tools-commit", required=True)
    parser.add_argument("--testgo-readback", action="store_true")
    parser.add_argument("--archive-root", type=Path)
    options = parser.parse_args()
    try:
        return run(options)
    except Blocked as error:
        parser.exit(1, f"community review discovery failed: {error}\n")
    except (KeyError, OSError, TypeError, ValueError):
        parser.exit(1, "community review discovery failed: invalid configuration or repository response\n")


if __name__ == "__main__":
    raise SystemExit(main())
