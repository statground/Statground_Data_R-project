"""Discover Dot's R Community review requests and run the owner review worker."""

import argparse
from datetime import date, datetime
import fcntl
import json
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

from community_workshop_editions import EDITION_DIRECTORY, WORKSHOP_ID, committed_workshop_editions, workshop_edition_ids
from owned_publication import Blocked, Jobs, REQUEST_SCHEMA, canonical, digest, private_path, strict_json, verify_receipt
from owned_publication_workers import (Worker, command, community_review_inputs, exact_repo,
                                       exact_repo_origin, git, source_file, verify_community)
from qualify_webr_community_locales import receipt_artifact
from workshop_edition_readback import CHECKS as WORKSHOP_CHECKS, TESTGO, recheck_workshop_testgo_generation


REPOSITORY = "statground/web-r_contents"
BRANCH = re.compile(r"refs/heads/dot/r-community[-/](\d{4}-\d{2}-\d{2})(?:-[a-z0-9]+)*")
PULL = re.compile(r"refs/pull/([1-9]\d*)/head")
MANUSCRIPT = re.compile(r"r-community/posts/([a-f0-9-]{36})/(?:entry\.json|body\.md|locales\.json)")
COVER = re.compile(r"r-community/workshop-artwork/([a-z0-9][a-z0-9-]{0,119})/cover\.(?:json|webp)")
EDITION = re.compile(rf"{EDITION_DIRECTORY}/({WORKSHOP_ID.pattern})/edition\.json")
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
    requests = set()
    for ref, revision in refs.items():
        match = BRANCH.fullmatch(ref)
        if not match or revision not in pulls:
            continue
        try:
            slot = date.fromisoformat(match[1])
        except ValueError:
            continue
        if slot <= today:
            requests.add((slot, revision))
    for slot, revision in sorted(requests, reverse=True):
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
                f"{base}...{revision}", "--", "r-community/posts/", "r-community/workshop-artwork/", EDITION_DIRECTORY + "/")
    articles, covers, editions = set(), set(), set()
    for path in paths.decode("utf-8").split("\0"):
        article, cover, edition = MANUSCRIPT.fullmatch(path), COVER.fullmatch(path), EDITION.fullmatch(path)
        if article:
            articles.add(article[1])
        if cover:
            covers.add(cover[1])
        if edition:
            editions.add(edition[1])
    return sorted(articles | covers | editions), sorted(covers), sorted(editions)


def latest_testgo_selection(repo, base):
    paths = git(repo, "ls-tree", "-r", "--name-only", "-z", base, "--", "r-community/queue/")
    selections = sorted(path for path in paths.decode("utf-8").split("\0") if SELECTION.fullmatch(path))
    if not selections:
        raise Blocked("community_testgo_selection_missing")
    return selections[-1], source_file(repo, base, selections[-1])


def check_testgo(repo, base, tools_commit, selection, selected):
    document = strict_json(selected)
    if workshop_edition_ids(document):
        raise Blocked("workshop_edition_owner_review_required")
    covers = document["existing_workshop_cover_ids"]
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


def verify_workshop_readback_receipt(artifact, readback, ids, editions):
    if (readback.get("scope") != "live-test" or readback.get("origin") != TESTGO or readback.get("ids") != ids
            or not set(WORKSHOP_CHECKS).issubset(readback.get("checks", []))
            or artifact.files().get("community-workshop-editions.json") != canonical(editions)
            or readback.get("workshop_edition_sha256") != {uid: digest(canonical(row)) for uid, row in editions.items()}):
        raise Blocked("community_testgo_workshop_edition_receipt")
    recheck_workshop_testgo_generation(readback)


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
    edition_ids = workshop_edition_ids(selection)
    ids = sorted(set(articles + covers + edition_ids))
    if (not ids or len(articles + covers) != len(set(articles + covers)) or set(articles) & set(edition_ids)
            or not set(ids).issubset(reviewed["content_ids"])
            or any(not MANUSCRIPT.fullmatch(f"r-community/posts/{uid}/entry.json") for uid in articles)
            or any(not COVER.fullmatch(f"r-community/workshop-artwork/{slug}/cover.json") for slug in covers)):
        raise Blocked("community_testgo_review_selection_mismatch")
    paths = [f"r-community/posts/{uid}/" for uid in articles]
    paths += [f"r-community/workshop-artwork/{slug}/" for slug in covers]
    paths += [f"{EDITION_DIRECTORY}/{slug}/" for slug in edition_ids]

    # A later unrelated main commit must not create a new job for the same selection.
    revision = git(repo, "log", "-1", "--first-parent", "--format=%H", base, "--", selection_path).decode().strip()
    if not SHA.fullmatch(revision):
        raise Blocked("community_testgo_selection_revision")
    git(repo, "merge-base", "--is-ancestor", reviewed["commit_sha"], revision)
    if (strict_json(source_file(repo, revision, selection_path)) != selection
            or git(repo, "diff", "--name-only", reviewed["commit_sha"], revision, "--", *paths)
            or git(repo, "diff", "--name-only", revision, base, "--", *paths)):
        raise Blocked("community_testgo_selection_changed")
    if edition_ids:
        editions = committed_workshop_editions(repo, revision, edition_ids)
        reviewed_editions = strict_json(artifact.files().get("community-workshop-editions.json", b"{}"))
        if any(reviewed_editions.get(uid) != row for uid, row in editions.items()):
            raise Blocked("community_testgo_workshop_edition_not_reviewed")

    request = {"schema": REQUEST_SCHEMA, "app": "webr", "job_type": "community.review",
               "target_environment": "testgo", "run_key": reviewed["run_key"], "repository": REPOSITORY,
               "commit_sha": revision, "content_ids": ids, "idempotency_key": "community:testgo:" + revision}
    approval = {**request, "repository_path": str(repo), "tools_commit": tools_commit,
                "selection_path": selection_path, "selection_commit": revision, "archive_root": str(archive_root)}
    jobs = Jobs(state)
    job, created = jobs.submit(request)
    if job["state"] == "test_verified":
        receipt, verified_artifact = receipt_artifact(state, key, job["job_id"], {"test_verified"})
        readback = receipt["evidence"]["test_readback"]
        if edition_ids:
            verify_workshop_readback_receipt(verified_artifact, readback, ids, editions)
        else:
            signed_approval = {**approval, "tools_commit": verified_artifact.manifest["runtime"]["controller_commit"]}
            fresh = verify_community(request, signed_approval, verified_artifact)
            if {**fresh, "scope": "live-test"} != readback:
                raise Blocked("community_testgo_previous_readback_changed")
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
                      "workshop_editions": len(edition_ids),
                      "community_authority": readback["generation"]}))
    return 0


def run(options):
    if not SHA.fullmatch(options.tools_commit):
        raise Blocked("community_review_config")
    if options.testgo_readback:
        base = remote_revisions(options.repo)[MAIN]
        fetch(options.repo, MAIN, base)
        exact_repo(options.repo, REPOSITORY, options.tools_commit)
        path, body = latest_testgo_selection(options.repo, base)
        selection = strict_json(body)
        if "owner_review" not in selection:
            return check_testgo(options.repo, base, options.tools_commit, path, body)
        if options.archive_root is None:
            raise Blocked("community_testgo_archive_root_missing")
        key = private_path(options.receipt_key).read_bytes()
        if len(key) != 32:
            raise Blocked("community_review_config")
        return record_testgo(options.repo, base, options.tools_commit, path, selection,
                             options.state, key, options.archive_root)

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
        fetch(options.repo, MAIN, base)
        exact_repo(options.repo, REPOSITORY, options.tools_commit)
        started = 0
        failed = False
        for slot, revision, pulls in discover(refs, datetime.now(ZoneInfo("Asia/Seoul")).date()):
            try:
                fetch(options.repo, f"refs/pull/{pulls[-1]}/head", revision)
                ids, covers, editions = review_ids(options.repo, base, revision)
                if not ids:
                    continue
                run_key = f"{slot}T18:30:00+09:00"
                request = {"schema": REQUEST_SCHEMA, "app": "webr", "job_type": "community.review",
                           "target_environment": "testgo", "run_key": run_key, "repository": REPOSITORY,
                           "commit_sha": revision, "content_ids": ids,
                           "idempotency_key": f"community-review:{slot}:{revision}"}
                job, created = jobs.submit(request)
                if job["state"] == "validated":
                    receipt = verify_receipt(key, job["receipt"])
                    if receipt["job_id"] != job["job_id"] or receipt["evidence"].get("review_only") is not True:
                        raise Blocked("community_review_receipt_mismatch")
                    result = job
                else:
                    approval = {**request, "repository_path": str(options.repo),
                                "tools_commit": options.tools_commit, "review_cover_ids": covers,
                                "review_workshop_edition_ids": editions}
                    result = Worker(jobs, {"webr": key}, [approval]).run(job["job_id"])
                    if result is None:
                        continue
                    started += job["state"] not in {"blocked", "failed"}
                print(json.dumps({"pull_requests": pulls, "commit_sha": revision, "created": created,
                                  "job_id": job["job_id"], "state": result["state"], "reason": result["reason"]}))
                failed |= result["state"] in {"failed", "blocked"}
                if started >= 3:
                    break
            except (Blocked, OSError, ValueError):
                print(json.dumps({"pull_requests": pulls, "commit_sha": revision, "state": "blocked",
                                  "reason": "community_review_source_or_receipt"}))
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
