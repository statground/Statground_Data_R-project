"""Bind existing Workshop covers to signed owner review and live readback."""

import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from community_editorial_handoff import SignedEditorialInput
from community_workshop_cover_assets import WORKSHOP_COVER_DIR, validate_cover
from owned_publication import Blocked, HEX, digest, matches, private_path, strict_json
from owned_publication_workers import command, community_input, exact_repo, git, source_file, verify_community
from qualify_webr_community_locales import (
    CANDIDATE_SCHEMA, COMMIT, MAX_CANDIDATE, PUBLIC_ORIGINS, REPOSITORY, SELECTION, ReviewedEditorialBatch, receipt_artifact,
)


def public_cover_parents(repo, tools_revision, covers, parent):
    expected = {row["slug"]: [row["uuid"], row["base_cover"]] for row in covers}
    with TemporaryDirectory() as temp:
        root = Path(temp)
        (root / "inventory.py").write_bytes(source_file(repo, tools_revision, "r-community/tools/inventory.py"))
        script = (
            "import json,sys; from inventory import workshops; "
            "r=workshops(True, origin=sys.argv[1], require_authority=True); "
            "print(json.dumps([r['community_authority'], "
            "{w['slug']: [w['uuid'], w['cover_image_url']] for w in r['events'] if w['slug'] in sys.argv[2:]}]))"
        )
        for origin in PUBLIC_ORIGINS:
            observed = strict_json(command([sys.executable, "-EsB", "-c", script, origin, *expected],
                                           cwd=root, timeout=30))
            if observed != [parent, expected]:
                raise Blocked("workshop_cover_public_parent_changed")


def cover_assets(repo, revision, review_revision, covers, test_artifact, review_artifact):
    tested = strict_json(test_artifact.files()["community-cover-digests.json"])
    reviewed = strict_json(review_artifact.files()["community-cover-digests.json"])
    for cover in covers:
        descriptor = {"workshop_uuid": cover["uuid"], "sha256": cover["sha256"]}
        if tested.get(cover["slug"]) != descriptor or reviewed.get(cover["slug"]) != descriptor:
            raise Blocked("workshop_cover_review_digest")
    return committed_cover_assets(repo, revision, review_revision, covers)


def committed_cover_assets(repo, revision, review_revision, covers):
    images = {}
    used_bytes = 0
    for cover in covers:
        slug, uuid, checksum = cover["slug"], cover["uuid"], cover["sha256"]
        path = f"r-community/workshop-artwork/{slug}"
        if (not matches(HEX, checksum)
                or cover["source_path"] != path + "/cover.webp" or cover["mime_type"] != "image/webp"):
            raise Blocked("workshop_cover_review_digest")
        metadata = source_file(repo, revision, path + "/cover.json")
        blob = source_file(repo, revision, path + "/cover.webp")
        if (metadata != source_file(repo, review_revision, path + "/cover.json")
                or blob != source_file(repo, review_revision, path + "/cover.webp")):
            raise Blocked("workshop_cover_review_source")
        info = strict_json(metadata)
        if (info["workshop_slug"] != slug or info["workshop_uuid"] != uuid or info["sha256"] != checksum
                or info["mime_type"] != "image/webp" or info["alt_ko"] != cover["alt_ko"]
                or not isinstance(cover["alt_ko"], str) or not cover["alt_ko"].strip()):
            raise Blocked("workshop_cover_review_metadata")
        target = f"{WORKSHOP_COVER_DIR}/{checksum}.webp"
        validate_cover(target, blob)
        used_bytes += len(blob)
        if used_bytes > MAX_CANDIDATE:
            raise Blocked("workshop_cover_size")
        images[slug] = {"uuid": uuid, "path": target, "alt": cover["alt_ko"], "bytes": blob}
    return images


def reviewed_cover_candidate(settings, *, expected_candidate_sha256=None):
    if set(settings) != {"state", "candidate", "selection", "test_job_id"} or not matches(SELECTION, settings["selection"]):
        raise Blocked("workshop_cover_config")
    state = private_path(Path(settings["state"]).absolute(), directory=True)
    with private_path(Path(settings["candidate"])).open("rb") as stream:
        body = stream.read(MAX_CANDIDATE + 1)
    if len(body) > MAX_CANDIDATE:
        raise Blocked("workshop_cover_candidate_size")
    if expected_candidate_sha256 is not None and digest(body) != expected_candidate_sha256:
        raise Blocked("community_editorial_packet_candidate_digest")
    candidate = strict_json(body)
    if candidate["schema"] != CANDIDATE_SCHEMA or candidate["articles"] != [] or candidate["test_article_locale_sha256"] != {}:
        raise Blocked("workshop_cover_selection")
    key = private_path(state / "receipt.key").read_bytes()
    test_job = settings["test_job_id"]
    tested, test_artifact = receipt_artifact(state, key, test_job, {"test_verified"})
    request = tested["request"]
    revision = request["commit_sha"]
    repo = private_path(state / "git", directory=True)
    exact_repo(repo, REPOSITORY, revision)
    selection_bytes = source_file(repo, revision, settings["selection"])
    if candidate["editorial_source_revision"] != revision or candidate["selection_sha256"] != digest(selection_bytes):
        raise Blocked("workshop_cover_selection_revision")
    tools_revision = test_artifact.manifest["runtime"]["controller_commit"]
    if not matches(COMMIT, tools_revision):
        raise Blocked("workshop_cover_tools_revision")
    approval = {"repository_path": str(repo), "tools_commit": tools_revision, "archive_root": str(state)}
    selection = community_input(request, approval, test_artifact)
    covers = candidate["covers"]
    if (selection != strict_json(selection_bytes) or selection["community_uuids"] or not covers
            or selection.get("existing_workshop_edition_ids")
            or [cover["slug"] for cover in covers] != selection["existing_workshop_cover_ids"]):
        raise Blocked("workshop_cover_selection_identity")
    proof = selection["owner_review"]
    review_revision = proof["commit_sha"]
    if (proof != candidate["owner_review"] or review_revision != candidate["review_commit"]
            or candidate["review_commit"] != selection["review_commit"]
            or candidate["review_artifact_id"] != selection["review_artifact_id"]
            or candidate["review_artifact_id"] != "owner:" + proof["job_id"]):
        raise Blocked("workshop_cover_review_binding")
    review, original = receipt_artifact(state, key, proof["job_id"], {"validated", "test_verified"})
    if (review["request"]["commit_sha"] != review_revision or original.zip_sha256 != proof["artifact_sha256"]
            or not set(selection["existing_workshop_cover_ids"]).issubset(review["request"]["content_ids"])):
        raise Blocked("workshop_cover_review_artifact")
    git(repo, "merge-base", "--is-ancestor", review_revision, revision)
    images = cover_assets(repo, revision, review_revision, covers, test_artifact, original)
    readback = tested["evidence"]["test_readback"]
    if (readback["scope"] != "live-test" or readback["origin"] != "https://testgo.web-r.org"
            or set(readback["ids"]) != set(images) or not {"covers", "sitemap"}.issubset(readback["checks"])
            or readback["article_locale_sha256"] != {} or not matches(HEX, readback["generation"])
            or readback["generation"] != candidate["test_community_authority"]):
        raise Blocked("workshop_cover_test_readback")
    parent = candidate["expected_community_authority"]
    if not matches(HEX, parent):
        raise Blocked("workshop_cover_public_parent")
    evidence = {"workshop_cover_candidate_sha256": digest(body), "workshop_cover_test_job_id": test_job,
                "workshop_cover_public_parent": parent}
    return ReviewedEditorialBatch(candidate, body, request, approval, test_artifact, readback, evidence, covers=images)


def qualify(settings, *, expected_candidate_sha256=None):
    if isinstance(settings, SignedEditorialInput):
        if settings.entry["candidate_sha256"] != expected_candidate_sha256:
            raise Blocked("community_editorial_packet_candidate_digest")
        settings.verify_testgo()
        covers = settings.candidate["covers"]
        parent = settings.candidate["expected_community_authority"]
        images = committed_cover_assets(settings.repo, settings.entry["source_commit"],
                                        settings.candidate["review_commit"], covers)
        public_cover_parents(settings.repo, settings.entry["tools_commit"], covers, parent)
        return images, {"workshop_cover_candidate_sha256": expected_candidate_sha256,
                        "workshop_cover_test_job_id": settings.entry["test_job_id"], "workshop_cover_public_parent": parent}
    reviewed = reviewed_cover_candidate(settings, expected_candidate_sha256=expected_candidate_sha256)
    if {**verify_community(reviewed.request, reviewed.approval, reviewed.artifact), "scope": "live-test"} != reviewed.test_readback:
        raise Blocked("workshop_cover_test_parent_changed")
    public_cover_parents(Path(reviewed.approval["repository_path"]), reviewed.approval["tools_commit"],
                         reviewed.candidate["covers"], reviewed.proof["workshop_cover_public_parent"])
    return reviewed.covers, reviewed.proof
