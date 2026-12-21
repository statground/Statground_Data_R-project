"""Prepare an immutable transfer from the signed Workshop TEST selection."""

from pathlib import Path

from community_workshop_editions import committed_workshop_editions, workshop_edition_ids
from owned_publication import Blocked, HEX, canonical, digest, matches, private_path, strict_json
from owned_publication_workers import community_input, exact_repo, git, source_file
from qualify_webr_community_locales import COMMIT, REPOSITORY, SELECTION, ReviewedEditorialBatch, receipt_artifact
from workshop_edition_readback import CHECKS, TESTGO


KIND = "workshop-editions"
SCHEMA = "webr.workshop.editions.production-candidate.v1"


def reviewed_candidate(settings):
    if set(settings) != {"state", "test_job_id", "selection", "expected_community_authority"}:
        raise Blocked("workshop_edition_candidate_settings")
    state = private_path(Path(settings["state"]).absolute(), directory=True)
    selection_path = settings["selection"]
    authority = settings["expected_community_authority"]
    if not matches(SELECTION, selection_path) or not matches(HEX, authority):
        raise Blocked("workshop_edition_candidate_settings")
    key = private_path(state / "receipt.key").read_bytes()
    tested, artifact = receipt_artifact(state, key, settings["test_job_id"], {"test_verified"})
    request = tested["request"]
    commit = request["commit_sha"]
    tools = artifact.manifest["runtime"]["controller_commit"]
    if not matches(COMMIT, tools):
        raise Blocked("workshop_edition_candidate_tools")
    repo = private_path(state / "git", directory=True)
    exact_repo(repo, REPOSITORY, commit)
    raw = source_file(repo, commit, selection_path)
    selection = strict_json(raw)
    ids = workshop_edition_ids(selection)
    if not ids or selection["community_uuids"] or selection["existing_workshop_cover_ids"]:
        raise Blocked("workshop_edition_candidate_selection")
    approval = {"repository_path": str(repo), "tools_commit": tools}
    if community_input(request, approval, artifact) != selection:
        raise Blocked("workshop_edition_candidate_selection")
    editions = committed_workshop_editions(repo, commit, ids)
    owner = selection["owner_review"]
    previous, original = receipt_artifact(state, key, owner["job_id"], {"validated", "test_verified"})
    review_commit = owner["commit_sha"]
    if (selection["review_commit"] != review_commit or selection["review_artifact_id"] != "owner:" + owner["job_id"]
            or review_commit != previous["request"]["commit_sha"] or original.zip_sha256 != owner["artifact_sha256"]
            or not set(ids).issubset(previous["request"]["content_ids"])):
        raise Blocked("workshop_edition_candidate_review")
    git(repo, "merge-base", "--is-ancestor", review_commit, commit)
    reviewed = strict_json(original.files().get("community-workshop-editions.json", b"{}"))
    if (any(reviewed.get(uid) != edition for uid, edition in editions.items())
            or committed_workshop_editions(repo, review_commit, ids) != editions
            or artifact.files().get("community-workshop-editions.json") != canonical(editions)):
        raise Blocked("workshop_edition_candidate_source")
    readback = tested["evidence"]["test_readback"]
    hashes = {uid: digest(canonical(edition)) for uid, edition in editions.items()}
    if (readback["scope"] != "live-test" or readback["origin"] != TESTGO or readback["ids"] != sorted(ids)
            or not set(CHECKS).issubset(readback["checks"]) or readback["workshop_edition_sha256"] != hashes
            or not matches(HEX, readback["generation"]) or not matches(HEX, readback["workshop_editorial_generation"])):
        raise Blocked("workshop_edition_candidate_test")
    candidate = {"schema": SCHEMA, "editorial_source_revision": commit, "selection_sha256": digest(raw),
                 "expected_community_authority": authority, "test_community_authority": readback["generation"],
                 "test_workshop_editorial_generation": readback["workshop_editorial_generation"],
                 "test_workshop_edition_sha256": hashes, "workshop_editions": editions, "owner_review": owner,
                 "review_commit": review_commit, "review_artifact_id": selection["review_artifact_id"]}
    return ReviewedEditorialBatch(candidate, canonical(candidate), request, approval, artifact, readback, {})
