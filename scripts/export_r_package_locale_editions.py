"""Project a reviewed package edition from the Korean CDN publication."""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from pathlib import Path
from typing import Any

from export_r_ecosystem_cdn import CONTENT_SCHEMA, encrypt_document, normalize_language, write_json_atomic
from export_r_package_cdn import PACKAGE_MANIFEST_SCHEMA, encoded_document_bytes, package_detail_path
from validate_r_package_registry_v2 import decode_encrypted_document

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


def source_document(repo: Path, commit: str, path: str, key: bytes) -> dict[str, Any]:
    ref = f"{commit}:{path}"
    args = ["git", "-C", str(repo), "cat-file"]
    try:
        size = int(subprocess.check_output(args + ["-s", ref], stderr=subprocess.DEVNULL, timeout=10))
        if not 0 < size <= MAX_CDN_BYTES:
            raise ValueError(f"Korean package source exceeds its size bound: {path}")
        body = subprocess.check_output(args + ["blob", ref], stderr=subprocess.DEVNULL, timeout=15)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise ValueError(f"Korean package source is unavailable at the approved commit: {path}") from exc
    return decode_encrypted_document(body, path, key, max_plain_bytes=MAX_CDN_BYTES)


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
                and ("source_sha256" not in item or item["source_sha256"] == selected_source_digest(base))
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
                or edition.get("source_sha256") != selected_source_digest(base)):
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
        localized_packages[package_key] = {
            **base, **localized, "path": destination_path, "source_sha256": edition["source_sha256"],
        }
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
