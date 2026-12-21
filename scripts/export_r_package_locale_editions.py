"""Project a reviewed package edition from the Korean CDN publication."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path
from typing import Any

from export_r_ecosystem_cdn import (
    CONTENT_SCHEMA, content_secret, derive_key, encrypt_document, load_env, normalize_language, write_json_atomic,
)
from export_r_package_cdn import (
    PACKAGE_MANIFEST_SCHEMA, PACKAGE_REGISTRY_SCHEMA, document_metadata, encoded_document_bytes,
    package_detail_path, package_v2_shard_id,
)
from r_ecosystem_locales import SUPPORTED_LANGUAGES
from validate_r_package_registry_v2 import EXACT_COMMIT_BASE, KINDS, decode_encrypted_document

SELECTION_SCHEMA = "web-r.r-ecosystem.approved-package-editions.v1"
HEX40 = re.compile(r"[0-9a-f]{40}")
HEX64 = re.compile(r"[0-9a-f]{64}")
PACKAGE_NAME = re.compile(r"[A-Za-z][A-Za-z0-9.]*")
MAX_SELECTION_BYTES = 1024 * 1024
MAX_CDN_BYTES = 32 * 1024 * 1024
SOURCE_FIELDS = ("repository", "package_name", "latest_version", "published_at", "title", "description")


def bounded_read(path: Path, limit: int) -> bytes:
    with path.open("rb") as file:
        data = file.read(limit + 1)
    if not data or len(data) > limit:
        raise ValueError(f"{path.name} exceeds the input size bound")
    return data


def unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    values = dict(pairs)
    if len(values) != len(pairs):
        raise ValueError("duplicate field in approved package editions")
    return values


def selected_source_digest(source: dict[str, Any]) -> str:
    fields = {name: source.get(name, "") for name in SOURCE_FIELDS}
    encoded = json.dumps(fields, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def package_edition_source_digest(source: dict[str, Any]) -> str:
    reviewed = source.get("published_source_sha256")
    if (source.get("published_locales") == list(SUPPORTED_LANGUAGES)
            and isinstance(reviewed, str) and HEX64.fullmatch(reviewed)):
        return reviewed
    return selected_source_digest(source)


def retain_approved_package_editions(
    repo: Path, previous_base_url: str, packages: dict[str, Any], details: dict[str, Any], key: bytes,
) -> int:
    if not previous_base_url:
        return 0
    if not EXACT_COMMIT_BASE.fullmatch(previous_base_url):
        raise ValueError("previous package CDN base must be an exact immutable commit")
    commit = previous_base_url.rsplit("@", 1)[1]
    previous = source_document(repo, commit, "packages/ko/index.json", key)
    if previous.get("schema") != PACKAGE_MANIFEST_SCHEMA or previous.get("language") != "ko":
        raise ValueError("previous Korean package manifest is invalid")
    retained = 0
    for package_key, item in previous["packages"].items():
        source = packages.get(package_key)
        if (source is None or item.get("published_locales") != list(SUPPORTED_LANGUAGES)
                or item.get("published_source_sha256") != selected_source_digest(source)):
            continue
        localized = {field: item.get(field) for field in ("title", "description")}
        if not all(isinstance(value, str) and value.strip() for value in localized.values()):
            raise ValueError(f"approved Korean package summary is incomplete: {package_key}")
        source.update(localized, published_locales=item["published_locales"],
                      published_source_sha256=item["published_source_sha256"])
        for profile in details[source["package_name"].lower()]["source_profiles"]:
            if all(profile.get(field) == source.get(field) for field in SOURCE_FIELDS[:3]):
                profile.update(localized)
        retained += 1
    return retained


def source_blob(repo: Path, commit: str, path: str) -> bytes:
    ref = f"{commit}:{path}"
    args = ["git", "-C", str(repo), "cat-file"]
    try:
        size = int(subprocess.check_output(args + ["-s", ref], stderr=subprocess.DEVNULL, timeout=10))
        if not 0 < size <= MAX_CDN_BYTES:
            raise ValueError(f"package source exceeds its size bound: {path}")
        return subprocess.check_output(args + ["blob", ref], stderr=subprocess.DEVNULL, timeout=15)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise ValueError(f"package source is unavailable at the approved commit: {path}") from exc


def source_document(repo: Path, commit: str, path: str, key: bytes) -> dict[str, Any]:
    return decode_encrypted_document(source_blob(repo, commit, path), path, key, max_plain_bytes=MAX_CDN_BYTES)


def refresh_edition_registry(
    repo: Path, commit: str, package_key: str, catalog_item: dict[str, Any],
    detail_metadata: dict[str, Any], key: bytes,
) -> dict[str, dict[str, Any]]:
    root_path = "packages/ko/v2/registry.json"
    registry = source_document(repo, commit, root_path, key)
    if (registry.get("schema") != PACKAGE_REGISTRY_SCHEMA or registry.get("shadow") is not True
            or registry.get("language") != "ko"
            or not EXACT_COMMIT_BASE.fullmatch(registry["previous_release"]["immutable_base_url"])):
        raise ValueError("invalid canonical shadow registry")
    shard_count = registry["shard_count"]
    documents = {}
    for kind, identity, value in (
        ("catalog", package_key, catalog_item),
        ("details", catalog_item["package_name"].lower(), {
            "package_name": catalog_item["package_name"].lower(), **detail_metadata,
        }),
    ):
        bucket = package_v2_shard_id(identity, shard_count)
        entry = registry[f"{kind}_shards"][bucket]
        path = f"packages/ko/v2/{kind}/{bucket:02d}.json"
        body = source_blob(repo, commit, path)
        shard = decode_encrypted_document(body, path, key, max_plain_bytes=MAX_CDN_BYTES)
        if (entry.get("path") != path or entry.get("total_bytes") != len(body)
                or entry.get("manifest_digest") != hashlib.sha256(body).hexdigest()
                or entry.get("item_count") != len(shard["items"]) or identity not in shard["items"]):
            raise ValueError(f"candidate shadow registry has an invalid {kind} shard")
        shard["items"][identity] = value
        documents[path] = encrypt_document(shard, key, path, "ko", "", compress=True)
        metadata = document_metadata(path, documents[path])
        entry.update(total_bytes=metadata["bytes"], manifest_digest=metadata["sha256"])
    seed_fields = ("shard_id", "item_count", "total_bytes", "manifest_digest")
    seed = {kind: [{field: entry[field] for field in seed_fields} for entry in registry[f"{kind}_shards"]]
            for kind in KINDS}
    registry["release_id"] = hashlib.sha256(
        json.dumps(seed, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
    ).hexdigest()
    documents[root_path] = encrypt_document(registry, key, root_path, "ko", "", compress=True)
    return documents


def finalize_package_edition_cluster(
    repo: Path, reviewed_commit: str, candidate_commit: str, package_key: str,
    reviewed_editions_path: Path, reviewed_editions_sha256: str, destination: Path, key: bytes,
) -> dict[str, str]:
    if not all(HEX40.fullmatch(commit) for commit in (reviewed_commit, candidate_commit)):
        raise ValueError("package publication requires complete commit IDs")
    if subprocess.run(
        ["git", "-C", str(repo), "merge-base", "--is-ancestor", reviewed_commit, candidate_commit],
        capture_output=True, timeout=15,
    ).returncode != 0:
        raise ValueError("candidate does not descend from approved Korean publication")
    review_bytes = bounded_read(reviewed_editions_path, MAX_SELECTION_BYTES)
    if hashlib.sha256(review_bytes).hexdigest() != reviewed_editions_sha256:
        raise ValueError("approved edition review digest mismatch")
    review = json.loads(review_bytes, object_pairs_hook=unique_fields)
    editions = review["editions"]
    if review.get("package_key") != package_key or set(editions) != set(SUPPORTED_LANGUAGES):
        raise ValueError("approved editions do not match the complete locale cluster")
    manifest_path = "packages/ko/index.json"
    manifest = source_document(repo, reviewed_commit, manifest_path, key)
    base = manifest["packages"][package_key]
    identity = {field: base[field] for field in SOURCE_FIELDS[:4]}
    name = identity["package_name"]
    detail_path = package_detail_path("ko", name)
    if (manifest.get("schema") != PACKAGE_MANIFEST_SCHEMA or manifest.get("language") != "ko"
            or base.get("key") != package_key or base.get("path") != detail_path
            or not PACKAGE_NAME.fullmatch(name) or base["latest_version"] != review.get("reference_version_observed")
            or not base["published_at"] or source_document(repo, candidate_commit, manifest_path, key) != manifest):
        raise ValueError("Korean publication changed after the edition review")
    source_digest = package_edition_source_digest(base)
    for locale, edition in editions.items():
        if any(not isinstance(edition[field], str) or not edition[field].strip() or len(edition[field]) > limit
               for field, limit in (("title", 260), ("description", 4000))):
            raise ValueError(f"unusable reviewed title or description for {locale}")
        if locale == "ko":
            continue
        language = normalize_language(locale)
        path = package_detail_path(language, name)
        index = source_document(repo, candidate_commit, f"packages/{language}/index.json", key)
        item = index["packages"][package_key]
        payload = source_document(repo, candidate_commit, path, key)
        profile = payload["detail"]["profile"]
        expected = {**identity, **{field: edition[field].strip() for field in ("title", "description")}}
        if (index.get("schema") != PACKAGE_MANIFEST_SCHEMA or index.get("language") != language
                or item.get("key") != package_key or item.get("path") != path or item.get("base_url")
                or item.get("source_sha256") != source_digest or payload.get("schema") != CONTENT_SCHEMA
                or payload.get("kind") != "package_detail"
                or any(item.get(field) != value or profile.get(field) != value for field, value in expected.items())):
            raise ValueError(f"candidate does not match the approved edition for {locale}")
    payload = source_document(repo, candidate_commit, detail_path, key)
    if payload != source_document(repo, reviewed_commit, detail_path, key):
        raise ValueError("Korean package detail changed after the edition review")
    detail = payload["detail"]
    if (payload.get("schema") != CONTENT_SCHEMA or payload.get("kind") != "package_detail"
            or any(detail["profile"].get(field) != value for field, value in identity.items())):
        raise ValueError("Korean package detail does not match the manifest identity")
    localized = {field: editions["ko"][field].strip() for field in ("title", "description")}
    base.update(localized, published_locales=list(SUPPORTED_LANGUAGES), published_source_sha256=source_digest)
    detail["profile"].update(localized)
    for profile in detail.get("source_profiles", []):
        if all(profile.get(field) == identity[field] for field in SOURCE_FIELDS[:3]):
            profile.update(localized)
    documents = {path: encrypt_document(document, key, path, "ko", "", compress=True)
                 for path, document in ((manifest_path, manifest), (detail_path, payload))}
    documents.update(refresh_edition_registry(
        repo, candidate_commit, package_key, base, document_metadata(detail_path, documents[detail_path]), key,
    ))
    destination.mkdir(parents=True, exist_ok=False)
    result = {}
    for path, envelope in documents.items():
        write_json_atomic(destination / path, envelope)
        result[path] = hashlib.sha256(encoded_document_bytes(envelope)).hexdigest()
    return result


def export_approved_editions(
    repo: Path, commit: str, selection_path: Path, selection_sha256: str, language: str,
    destination: Path, key: bytes, *, dry_run: bool,
) -> dict[str, Any]:
    language = normalize_language(language)
    if language == "ko" or not HEX40.fullmatch(commit) or not HEX64.fullmatch(selection_sha256):
        raise ValueError("a package edition requires a non-Korean language, full commit, and selection SHA-256")
    selection_bytes = bounded_read(selection_path, MAX_SELECTION_BYTES)
    if hashlib.sha256(selection_bytes).hexdigest() != selection_sha256:
        raise ValueError("approved package selection digest mismatch")
    selection = json.loads(selection_bytes, object_pairs_hook=unique_fields)
    if (not isinstance(selection, dict) or selection.get("schema") != SELECTION_SCHEMA
            or not isinstance(selection.get("language"), str)
            or normalize_language(selection["language"]) != language):
        raise ValueError("approved package selection does not match the requested language")
    review_commit = selection.get("base_commit")
    if not isinstance(review_commit, str) or not HEX40.fullmatch(review_commit):
        raise ValueError("approved package selection is missing its Korean review commit")
    if review_commit != commit:
        # The owner can reuse a selection after unrelated canonical updates.
        # Every selected source digest still has to match in the new commit.
        ancestry = subprocess.run(
            ["git", "-C", str(repo), "merge-base", "--is-ancestor", review_commit, commit],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15,
        )
        if ancestry.returncode != 0:
            raise ValueError("current Korean commit does not descend from the reviewed publication")
    editions = selection.get("packages")
    if not isinstance(editions, dict) or not 1 <= len(editions) <= 200:
        raise ValueError("approved package selection must contain between 1 and 200 packages")

    source = source_document(repo, commit, "packages/ko/index.json", key)
    if (source.get("schema") != PACKAGE_MANIFEST_SCHEMA or source.get("language") != "ko"
            or not isinstance(source.get("packages"), dict) or not isinstance(source.get("generated_at"), str)):
        raise ValueError("invalid Korean package manifest")
    manifest_path = f"packages/{language}/index.json"
    try:
        existing_manifest = subprocess.check_output(
            ["git", "-C", str(repo), "ls-tree", commit, "--", manifest_path],
            stderr=subprocess.DEVNULL, timeout=10,
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise ValueError("could not check the previous package locale inventory") from exc
    previous = source_document(repo, commit, manifest_path, key) if existing_manifest else {
        "schema": PACKAGE_MANIFEST_SCHEMA, "language": language, "packages": {}, "news": {},
    }
    if (previous.get("schema") != PACKAGE_MANIFEST_SCHEMA or previous.get("language") != language
            or not isinstance(previous.get("packages"), dict) or not isinstance(previous.get("news"), dict)):
        raise ValueError("invalid previous package locale manifest")

    localized_packages = {}
    for package_key, item in previous["packages"].items():
        base = source["packages"].get(package_key)
        if (isinstance(base, dict) and isinstance(item, dict)
                and all(item.get(field) == base.get(field) for field in SOURCE_FIELDS[:4])
                and ("source_sha256" not in item or item["source_sha256"] == package_edition_source_digest(base))
                and isinstance(item.get("package_name"), str) and PACKAGE_NAME.fullmatch(item["package_name"])
                and item.get("path") == package_detail_path(language, item["package_name"])):
            localized_packages[package_key] = item
    retained_packages = len(localized_packages.keys() - editions.keys())
    documents = {}
    for package_key, edition in sorted(editions.items()):
        base = source["packages"].get(package_key)
        if not isinstance(base, dict) or not isinstance(edition, dict):
            raise ValueError(f"package has no approved canonical item: {package_key}")
        repository, name, version, published_at = (base.get(field) for field in SOURCE_FIELDS[:4])
        if (not isinstance(name, str) or not PACKAGE_NAME.fullmatch(name)
                or not isinstance(repository, str) or not isinstance(version, str) or not version.strip()
                or not isinstance(published_at, str)
                or package_key != f"{repository.lower()}|{name.lower()}" or base.get("key") != package_key
                or edition.get("source_sha256") != package_edition_source_digest(base)):
            raise ValueError(f"package does not match the reviewed version and source text: {package_key}")
        title, description = (edition.get(field) for field in ("title", "description"))
        if (not isinstance(title, str) or not title.strip() or len(title) > 260
                or not isinstance(description, str) or not description.strip() or len(description) > 4000
                or (title.strip(), description.strip()) == (base.get("title"), base.get("description"))):
            raise ValueError(f"package edition lacks reviewed localized text: {package_key}")
        source_path = package_detail_path("ko", name)
        if base.get("path") != source_path:
            raise ValueError(f"package has an invalid canonical path: {package_key}")
        payload = source_document(repo, commit, source_path, key)
        detail = payload.get("detail")
        profile = detail.get("profile") if isinstance(detail, dict) else None
        if (payload.get("schema") != CONTENT_SCHEMA or payload.get("kind") != "package_detail"
                or not isinstance(profile, dict) or profile.get("package_name") != name
                or profile.get("repository") != repository or profile.get("latest_version") != version):
            raise ValueError(f"package detail does not match the reviewed registry item: {package_key}")
        localized = {"title": title.strip(), "description": description.strip()}
        profile.update(localized)
        for profile_row in detail.get("source_profiles", []):
            if profile_row.get("repository") == repository and profile_row.get("latest_version") == version:
                profile_row.update(localized)
        destination_path = package_detail_path(language, name)
        localized_packages[package_key] = {field: value for field, value in base.items()
                                           if field not in ("published_locales", "published_source_sha256")}
        localized_packages[package_key].update(localized, path=destination_path, source_sha256=edition["source_sha256"])
        documents[destination_path] = encrypt_document(payload, key, destination_path, language, "", compress=True)

    manifest = {"schema": PACKAGE_MANIFEST_SCHEMA, "language": language, "generated_at": source["generated_at"],
                "packages": localized_packages, "news": previous["news"]}
    documents[manifest_path] = encrypt_document(manifest, key, manifest_path, language, "", compress=True)
    if not dry_run:
        destination.mkdir(parents=True, exist_ok=False)
        for path, envelope in documents.items():
            write_json_atomic(destination / path, envelope)

    return {
        "schema": "web-r.r-ecosystem.package-locale-export.v1",
        "language": language,
        "base_commit": commit,
        "review_commit": review_commit,
        "selection_sha256": selection_sha256,
        "translated_packages": len(editions),
        "retained_packages": retained_packages,
        "dry_run": dry_run,
        "documents": {
            path: hashlib.sha256(encoded_document_bytes(documents[path])).hexdigest()
            for path in sorted(documents)
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare the Korean manifest and registry for a complete package edition cluster.")
    parser.add_argument("--cdn-checkout", required=True, type=Path)
    parser.add_argument("--reviewed-commit", required=True)
    parser.add_argument("--locale-candidate", required=True)
    parser.add_argument("--package-key", required=True)
    parser.add_argument("--reviewed-editions", required=True, type=Path)
    parser.add_argument("--reviewed-editions-sha256", required=True)
    parser.add_argument("--destination", required=True, type=Path)
    parser.add_argument("--env", required=True, type=Path)
    args = parser.parse_args()
    documents = finalize_package_edition_cluster(
        args.cdn_checkout, args.reviewed_commit, args.locale_candidate, args.package_key,
        args.reviewed_editions, args.reviewed_editions_sha256, args.destination,
        derive_key(content_secret(load_env(args.env))),
    )
    print(json.dumps({"package": args.package_key, "base": args.reviewed_commit,
                      "locale_candidate": args.locale_candidate, "documents": documents}, sort_keys=True))


if __name__ == "__main__":
    main()
