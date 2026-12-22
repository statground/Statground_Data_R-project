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
from tempfile import NamedTemporaryFile, TemporaryDirectory
from zoneinfo import ZoneInfo

from community_workshop_editions import EDITION_DIRECTORY, WORKSHOP_ID, committed_workshop_editions, workshop_edition_ids
from owned_publication import (Blocked, Jobs, REQUEST_SCHEMA, canonical, digest, private_path, signed_receipt,
                               strict_json, verify_receipt)
from owned_publication_workers import (Worker, command, community_review_inputs, exact_repo,
                                       exact_repo_origin, git, source_file, verify_community)
from qualify_webr_community_locales import receipt_artifact
from workshop_edition_readback import (CHECKS as WORKSHOP_CHECKS, TESTGO, current_workshop_testgo_generation,
                                       recheck_workshop_testgo_generation)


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
        return None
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
            "from inventory import authority, request\n"
            "body, headers = request('/blank/ajax_board/get_article_list/', "
            "{'tag': 'rcommunity', 'page': 1, 'page_size': 1})\n"
            "if body.get('pending') or body.get('partial') or not body.get('list'):\n"
            "    raise ValueError('R Community list unavailable')\n"
            "print(authority(headers))\n"
        )
        try:
            generation = command([sys.executable, "-EsB", "-c", script], cwd=scratch, timeout=35).decode().strip()
        except Blocked:
            raise Blocked("community_testgo_current_authority") from None
    if not re.fullmatch(r"[a-f0-9]{64}", generation):
        raise Blocked("community_testgo_current_authority")
    return generation


def verify_saved_testgo(repo, archive_root, request, receipt, artifact, *, authority=None,
                        tools_commit=None, overlay=None):
    approval = {"repository_path": str(repo), "archive_root": str(archive_root),
                "tools_commit": tools_commit or artifact.manifest["runtime"]["controller_commit"]}
    readback = verify_community(request, approval, artifact)
    expected = receipt["evidence"]["test_readback"]
    if authority is not None:
        expected = {**expected, "generation": authority}
    if overlay is not None:
        expected = {**expected, "workshop_editorial_generation": overlay}
    if {**readback, "scope": "live-test"} != expected:
        raise Blocked("community_testgo_previous_readback_changed")
    return readback


def readback_for_authority(repo, state, key, archive_root, receipt, artifact, authority, tools_commit, *,
                           future_tools=None, overlay=None):
    evidence = receipt["evidence"]
    previous = evidence["test_readback"]
    if previous["scope"] != "live-test":
        raise Blocked("community_testgo_saved_receipt")
    if previous["generation"] == authority and previous.get("workshop_editorial_generation") == overlay:
        return True

    if future_tools and artifact.manifest["runtime"]["controller_commit"] == future_tools[1]:
        tools_commit = future_tools[1]
    directory = state / "readbacks-by-authority"
    directory.mkdir(mode=0o700, exist_ok=True)
    private_path(directory, directory=True)
    generations = f"{authority}-{overlay}" if overlay else authority
    checkpoint = directory / f"{receipt['job_id']}-{generations}-{tools_commit}.json"
    updated = {**previous, "generation": authority}
    if overlay is not None:
        updated["workshop_editorial_generation"] = overlay
    expected = {**evidence, "test_readback": updated,
                "readback_tools_commit": tools_commit}
    try:
        raw = private_path(checkpoint).read_bytes()
    except FileNotFoundError:
        verify_saved_testgo(repo, archive_root, receipt["request"], receipt, artifact,
                            authority=authority, tools_commit=tools_commit, overlay=overlay)
        record = signed_receipt(key, receipt, "test_verified", expected)
        with NamedTemporaryFile(dir=directory) as temporary:
            temporary.write(canonical(record))
            temporary.flush()
            record_path = Path(temporary.name)
            # Link the completed receipt without replacing an existing one.
            try:
                os.link(record_path, checkpoint)
            except FileExistsError:
                pass
        return False
    cached = verify_receipt(key, strict_json(raw))
    if (cached["job_id"], cached["stage"], cached["request"], cached["evidence"]) != (
            receipt["job_id"], "test_verified", receipt["request"], expected):
        raise Blocked("community_testgo_saved_receipt_changed")
    return True


def check_active_testgo(repo, tools_commit, state, key, archive_root, *, reuse_signed=False, future_tools=None):
    receipts = signed_testgo_receipts(state, key)
    if not receipts:
        return False
    authority = current_testgo_authority(repo, tools_commit)
    checked = set()
    workshop_overlay = None
    for receipt in receipts:
        request = receipt["request"]
        readback = receipt["evidence"]["test_readback"]
        workshop_edition = bool(readback.get("workshop_edition_sha256"))
        selection = (tuple(request["content_ids"]), workshop_edition)
        if selection in checked or (not reuse_signed and receipt["evidence"]["test_readback"]["generation"] != authority):
            continue
        job_id = receipt["job_id"]
        current, artifact = receipt_artifact(state, key, job_id, {"test_verified"})
        if current != receipt:
            raise Blocked("community_testgo_saved_receipt_changed")
        exact_repo(repo, REPOSITORY, request["commit_sha"])
        reused = False
        if reuse_signed:
            if workshop_edition and workshop_overlay is None:
                workshop_authority, workshop_overlay = current_workshop_testgo_generation()
                if workshop_authority != authority:
                    raise Blocked("workshop_edition_testgo_authority_changed")
            reused = readback_for_authority(repo, state, key, archive_root, receipt, artifact, authority,
                                            tools_commit, future_tools=future_tools,
                                            overlay=workshop_overlay if workshop_edition else None)
        else:
            verify_saved_testgo(repo, archive_root, request, receipt, artifact)
        print(json.dumps({"state": "test_verified", "source_commit": request["commit_sha"],
                          "job_id": job_id, "created": False, "reused": reused,
                          "community_authority": authority}))
        checked.add(selection)
    return bool(checked)


def selection_verifier(repo, revision, tools_commit, future_tools):
    if future_tools:
        cutoff, verifier = future_tools
        after_cutoff = git(repo, "rev-list", "-1", "--ancestry-path", f"{cutoff}..{revision}").decode().strip()
        if after_cutoff == revision:
            return verifier
    return tools_commit


def record_testgo(repo, base, tools_commit, selection_path, selection, state, key, archive_root, *,
                  reuse_signed=False, future_tools=None):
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
    verifier = selection_verifier(repo, revision, tools_commit, future_tools)
    approval = {**request, "repository_path": str(repo), "tools_commit": verifier,
                "selection_path": selection_path, "selection_commit": revision, "archive_root": str(archive_root)}
    jobs = Jobs(state)
    job, created = jobs.submit(request)
    if job["state"] == "test_verified":
        receipt, verified_artifact = receipt_artifact(state, key, job["job_id"], {"test_verified"})
        readback = receipt["evidence"]["test_readback"]
        if reuse_signed:
            if edition_ids:
                authority, overlay = current_workshop_testgo_generation()
            else:
                authority, overlay = current_testgo_authority(repo, tools_commit), None
            readback_for_authority(repo, state, key, archive_root, receipt, verified_artifact, authority,
                                   tools_commit, future_tools=future_tools, overlay=overlay)
            readback = {**readback, "generation": authority}
        elif edition_ids:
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
        reuse_signed = getattr(options, "reuse_signed_testgo", False)
        future_tools = getattr(options, "future_testgo_tools", None)
        base = remote_revisions(options.repo)[MAIN]
        fetch(options.repo, MAIN, base)
        exact_repo(options.repo, REPOSITORY, options.tools_commit)
        if future_tools:
            cutoff, verifier = future_tools
            if not reuse_signed or not all(SHA.fullmatch(value) for value in future_tools):
                raise Blocked("community_review_config")
            git(options.repo, "merge-base", "--is-ancestor", cutoff, base)
            exact_repo(options.repo, REPOSITORY, verifier)
        registered = latest_testgo_selection(options.repo, base)
        selection = strict_json(registered[1]) if registered else {}
        if (reuse_signed or "owner_review" in selection) and options.archive_root is None:
            raise Blocked("community_testgo_archive_root_missing")
        if options.archive_root is not None:
            key = private_path(options.receipt_key).read_bytes()
            if len(key) != 32:
                raise Blocked("community_review_config")
            if "owner_review" in selection:
                return record_testgo(options.repo, base, options.tools_commit, registered[0], selection,
                                     options.state, key, options.archive_root,
                                     reuse_signed=reuse_signed, future_tools=future_tools)
            if check_active_testgo(options.repo, options.tools_commit, options.state, key, options.archive_root,
                                   reuse_signed=reuse_signed, future_tools=future_tools):
                return 0
        if reuse_signed:
            print(json.dumps({"state": "waiting_for_signed_selection", "source_commit": base}))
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
    parser.add_argument("--reuse-signed-testgo", action="store_true")
    parser.add_argument("--future-testgo-tools", nargs=2, metavar=("MAIN_CUTOFF", "VERIFIER_COMMIT"),
                        help="use an approved verifier for selections introduced after this main commit")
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
