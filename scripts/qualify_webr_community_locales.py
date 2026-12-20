"""Check a localized Community input against owner receipts and its live parents."""

import argparse
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
import json
from pathlib import Path
import re
import sqlite3
import sys
from tempfile import TemporaryDirectory
from zipfile import BadZipFile
from zoneinfo import ZoneInfo

from owned_publication import Blocked, HEX, Jobs, canonical, digest, matches, private_path, strict_json, verify_receipt
from owned_publication_workers import Artifact, command, community_input, exact_repo, git, source_file, verify_community


REPOSITORY = "statground/web-r_contents"
CANDIDATE_SCHEMA = "webr.r-community.production-candidate.v1"
LOCALES = frozenset(("ko", "en", "ja", "zh-Hans", "zh-Hant", "es", "fr", "de", "pt-BR", "ru", "id",
                     "vi", "th", "ms", "fil", "hi", "ar", "it", "nl", "pl", "sv", "tr", "uk"))
CHECKS = {"list", "title_search", "detail", "sitemap", "localized_html"}
COMMIT = re.compile(r"[a-f0-9]{40}")
SELECTION = re.compile(r"r-community/queue/[a-z0-9][a-z0-9-]{0,140}\.json")
PUBLIC_ORIGINS = ("https://www.web-r.org", "https://web-r.org")
MAX_CANDIDATE = 64 * 1024 * 1024


@dataclass(frozen=True)
class ReviewedEditorialBatch:
    candidate: dict
    candidate_bytes: bytes
    request: dict
    approval: dict
    artifact: Artifact
    test_readback: dict
    proof: dict
    covers: dict | None = None


def receipt_artifact(state, key, job, stages):
    if not matches(HEX, job):
        raise Blocked("community_owner_job_identity")
    db_path = private_path(state / "jobs.sqlite3")
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True, timeout=8)) as db:
        db.row_factory = sqlite3.Row
        row = Jobs.row(db.execute("SELECT * FROM jobs WHERE id=?", (job,)).fetchone())
    if row is None or row["state"] not in stages or row["state"] != row["checkpoint"]:
        raise Blocked("community_owner_checkpoint")
    receipt = verify_receipt(key, row["receipt"])
    request = receipt["request"]
    if (receipt["job_id"] != job or receipt["stage"] != row["state"] or request != row["request"]
            or (request["app"], request["job_type"], request["target_environment"], request["repository"])
            != ("webr", "community.review", "testgo", REPOSITORY)):
        raise Blocked("community_owner_receipt")
    artifact = Artifact.open(private_path(state / "artifacts" / job, directory=True))
    if (artifact.manifest["request_hash"] != job or artifact.manifest["commit_sha"] != request["commit_sha"]
            or receipt["evidence"]["artifact_sha256"] != artifact.zip_sha256
            or receipt["evidence"]["manifest_sha256"] != artifact.manifest_sha256):
        raise Blocked("community_owner_artifact")
    return receipt, artifact


def prove_articles(candidate, selection, test_artifact, review_artifact, readback):
    if candidate["covers"] or selection["existing_workshop_cover_ids"] or not selection["community_uuids"]:
        raise Blocked("community_locale_article_selection")
    articles = candidate["articles"]
    ids = selection["community_uuids"]
    if [article["uuid"] for article in articles] != ids:
        raise Blocked("community_locale_candidate_ids")
    # Review artifacts record event occurrences in a separate collection.
    expected = sorted(({k: v for k, v in row.items() if k != "events"} for row in articles),
                      key=lambda row: row["uuid"])
    for artifact in (test_artifact, review_artifact):
        rows = strict_json(artifact.files()["r-community-review.json"])["drafts"]
        if sorted((row for row in rows if row["uuid"] in ids), key=lambda row: row["uuid"]) != expected:
            raise Blocked("community_locale_candidate_content")
    hashes = {}
    for article in articles:
        variants = article["locales"]["variants"]
        if set(variants) != LOCALES:
            raise Blocked("community_locale_incomplete")
        hashes[article["uuid"]] = {lang: digest(canonical(fields)) for lang, fields in variants.items()}
    if (readback["scope"] != "live-test" or readback["origin"] != "https://testgo.web-r.org"
            or set(readback["ids"]) != set(ids) or not CHECKS.issubset(readback["checks"])
            or not matches(HEX, readback["generation"]) or readback["generation"] != candidate["test_community_authority"]
            or hashes != readback["article_locale_sha256"] or hashes != candidate["test_article_locale_sha256"]):
        raise Blocked("community_locale_test_readback")
    return hashes


def publication_instant(value):
    if not isinstance(value, str) or len(value) < 19 or value[10] not in ('T', ' '):
        raise Blocked("community_locale_public_parent_time")
    try:
        instant = datetime.fromisoformat(value[:-1] + '+00:00' if value.endswith('Z') else value)
    except ValueError:
        raise Blocked("community_locale_public_parent_time") from None
    return instant if instant.tzinfo is not None else instant.replace(tzinfo=ZoneInfo("Asia/Seoul"))


def verify_public_parents(repo, tools_revision, articles, authority):
    if not matches(HEX, authority):
        raise Blocked("community_locale_public_authority")
    with TemporaryDirectory() as temp:
        path = Path(temp)
        (path / "inventory.py").write_bytes(source_file(repo, tools_revision, "r-community/tools/inventory.py"))
        script = (
            "import json,sys; from inventory import detail; "
            "r=detail(sys.argv[2], origin=sys.argv[1]); t=r['target']; "
            "print(json.dumps([r['authority'],r['base_sha256'],t['source_id'],t['created_at']]))"
        )
        for row in articles:
            expected = [authority, row["base_sha256"], row["source_id"]]
            created = publication_instant(row["original_created_at"])
            for origin in PUBLIC_ORIGINS:
                observed = strict_json(command([sys.executable, "-B", "-c", script, origin, row["uuid"]], cwd=path, timeout=30))
                if (not isinstance(observed, list) or len(observed) != 4 or observed[:3] != expected
                        or publication_instant(observed[3]) != created):
                    raise Blocked("community_locale_public_parent_changed")


def reviewed_locale_candidate(state, candidate_bytes, test_job, selection_path, archive_root):
    candidate = strict_json(candidate_bytes)
    if candidate["schema"] != CANDIDATE_SCHEMA or not matches(SELECTION, selection_path):
        raise Blocked("community_locale_candidate_schema")
    key = private_path(state / "receipt.key").read_bytes()
    test, artifact = receipt_artifact(state, key, test_job, {"test_verified"})
    request = test["request"]
    ref = request["commit_sha"]
    if not matches(COMMIT, ref) or candidate["editorial_source_revision"] != ref:
        raise Blocked("community_locale_selection_revision")
    repo = private_path(state / "git", directory=True)
    exact_repo(repo, REPOSITORY, ref)
    committed = source_file(repo, ref, selection_path)
    if digest(committed) != candidate["selection_sha256"]:
        raise Blocked("community_locale_selection_digest")
    tools_ref = artifact.manifest["runtime"]["controller_commit"]
    if not matches(COMMIT, tools_ref):
        raise Blocked("community_locale_tools_revision")
    approval = {"repository_path": str(repo), "tools_commit": tools_ref, "archive_root": str(archive_root)}
    selection = community_input(request, approval, artifact)
    if selection != strict_json(committed):
        raise Blocked("community_locale_selection_content")
    proof = selection["owner_review"]
    if (proof != candidate["owner_review"] or proof["commit_sha"] != selection["review_commit"]
            or selection["review_commit"] != candidate["review_commit"]
            or selection["review_artifact_id"] != candidate["review_artifact_id"]
            or selection["review_artifact_id"] != "owner:" + proof["job_id"]):
        raise Blocked("community_locale_review_binding")
    review, original = receipt_artifact(state, key, proof["job_id"], {"validated", "test_verified"})
    if (review["request"]["commit_sha"] != proof["commit_sha"] or not matches(COMMIT, proof["commit_sha"])
            or original.zip_sha256 != proof["artifact_sha256"]
            or not set(selection["community_uuids"]).issubset(review["request"]["content_ids"])):
        raise Blocked("community_locale_review_artifact")
    git(repo, "merge-base", "--is-ancestor", proof["commit_sha"], ref)
    signed_readback = test["evidence"]["test_readback"]
    hashes = prove_articles(candidate, selection, artifact, original, signed_readback)
    for row in candidate["articles"]:
        entry = strict_json(source_file(repo, ref, f"r-community/posts/{row['uuid']}/entry.json"))
        if row["events"] != entry["events"]:
            raise Blocked("community_locale_candidate_events")
    authority = candidate["expected_community_authority"]
    if not matches(HEX, authority):
        raise Blocked("community_locale_public_authority")
    preflight = {"schema": "webr.r-community.locale-preflight.v1", "status": "verified",
                 "candidate_sha256": digest(candidate_bytes), "selection_commit": ref,
                 "artifact_sha256": artifact.zip_sha256, "manifest_sha256": artifact.manifest_sha256,
                 "test_job_id": test_job, "review_job_id": proof["job_id"], "public_parent": authority,
                 "article_locale_sha256": hashes}
    return ReviewedEditorialBatch(candidate, candidate_bytes, request, approval, artifact, signed_readback, preflight)


def qualify(state, candidate_bytes, test_job, selection_path, archive_root):
    reviewed = reviewed_locale_candidate(state, candidate_bytes, test_job, selection_path, archive_root)
    fresh = verify_community(reviewed.request, reviewed.approval, reviewed.artifact)
    if {**fresh, "scope": "live-test"} != reviewed.test_readback:
        raise Blocked("community_locale_test_changed")
    verify_public_parents(Path(reviewed.approval["repository_path"]), reviewed.approval["tools_commit"],
                          reviewed.candidate["articles"], reviewed.proof["public_parent"])
    return reviewed.proof


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--test-job", required=True)
    parser.add_argument("--selection", required=True)
    parser.add_argument("--archive-root", required=True, type=Path)
    args = parser.parse_args()
    try:
        with private_path(args.candidate).open("rb") as f:
            candidate = f.read(MAX_CANDIDATE + 1)
        if len(candidate) > MAX_CANDIDATE:
            raise Blocked("community_locale_candidate_size")
        root = private_path(args.state.absolute(), directory=True)
        result = qualify(root, candidate, args.test_job, args.selection, args.archive_root)
    except Blocked as exc:
        parser.exit(1, f"{exc}\n")
    except (OSError, KeyError, TypeError, ValueError, sqlite3.Error, BadZipFile):
        parser.exit(1, "community_locale_preflight_invalid\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
