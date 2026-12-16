"""Discover Dot's R Community review requests and run the owner review worker."""

import argparse
from contextlib import closing
from datetime import date, datetime
import fcntl
import json
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

from owned_publication import (Blocked, Jobs, REQUEST_SCHEMA, canonical, digest, normalize, private_path,
                               verify_receipt)
from owned_publication_workers import (Worker, command, community_review_inputs, exact_repo,
                                       exact_repo_origin, git, source_file)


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


def check_testgo(repo, base, tools_commit):
    paths = git(repo, "ls-tree", "-r", "--name-only", "-z", base, "--", "r-community/queue/")
    selections = sorted(path for path in paths.decode("utf-8").split("\0") if SELECTION.fullmatch(path))
    if not selections:
        raise Blocked("community_testgo_selection_missing")
    selected = source_file(repo, base, selections[-1])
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
    print(json.dumps({"state": "test_verified", "source_commit": base, "selection": selections[-1],
                      "articles": len(proof["verified_community_uuids"]), "covers": len(proof["verified_cover_ids"]),
                      "held": len(proof["held_uuids"]), "community_authority": proof["community_authority"]}))
    return 0


def run(options):
    if not SHA.fullmatch(options.tools_commit):
        raise Blocked("community_review_config")
    if options.testgo_readback:
        base = remote_revisions(options.repo)[MAIN]
        fetch(options.repo, MAIN, base)
        exact_repo(options.repo, REPOSITORY, options.tools_commit)
        return check_testgo(options.repo, base, options.tools_commit)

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
    options = parser.parse_args()
    try:
        return run(options)
    except Blocked as error:
        parser.exit(1, f"community review discovery failed: {error}\n")
    except (KeyError, OSError, TypeError, ValueError):
        parser.exit(1, "community review discovery failed: invalid configuration or repository response\n")


if __name__ == "__main__":
    raise SystemExit(main())
