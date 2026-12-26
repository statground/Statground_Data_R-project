"""Bounded synthetic L2 -> private L3 fixture artifacts. No remote/DB exporter entrypoints."""

import base64
import gzip
import hashlib
import io
import json
import re
from datetime import datetime
from urllib.parse import urlsplit
from uuid import UUID

import export_admin_pipeline_monitor as monitor
import export_community_cdn as community
import export_r_ecosystem_cdn as ecosystem
import export_r_package_cdn as packages
from agent_jobs import operation_key, registry
from collection_jobs import KST
from owned_publication import canonical
from r_ecosystem_locales import SUPPORTED_LANGUAGES
from verify_community_generation_cdn import decrypt_document

JOBS = registry({})
PARENTS = {
    "packages": {"r.package"},
    "contents": {"r.social", "r.community"},
    "community": {"r.community", "r.digest"},
    "admin": {"r.package", "r.social", "r.community", "r.digest", "r.cdn"},
}
TASK = {"packages": "r.cdn", "contents": "r.cdn", "community": "r.publish", "admin": "admin.snapshot"}
ROOTS = {
    "packages": ("packages/ko/index.json", "packages/ko/versions.json", "packages/ko/v2/registry.json"),
    "contents": ("contents/ko/index.json",),
    "community": ("community/ko/index.json", "community/ko/workshop/index.json"),
    "admin": (monitor.SNAPSHOT_PATH,),
}
# Public test vector. Never accept an operator key or encrypt real data with this.
FIXTURE_KEY = hashlib.sha256(b"sg.goal7d.isolated.synthetic.only.v1").digest()


class Blocked(ValueError):
    pass


def require(ok, reason):
    if not ok:
        raise Blocked(reason)


def sha(data):
    return hashlib.sha256(data if isinstance(data, bytes) else canonical(data)).hexdigest()


def hexadecimal(value, length=64):
    return isinstance(value, str) and bool(re.fullmatch(rf"[a-f0-9]{{{length}}}", value))


def instant(value):
    parsed = datetime.fromisoformat(value.removesuffix("Z") + "+00:00" if value.endswith("Z") else value)
    require(parsed.utcoffset() is not None, "timezone_missing")
    return parsed


def present(record, fields, reason):
    require(all(isinstance(record.get(k), str) and record[k].strip() for k in fields.split()), reason)


def validate_item(item):
    present(
        item,
        "id revision source_id external_id provider original_title original_language original_url "
        "first_published updated_at license translation_revision",
        "source_missing",
    )
    require(
        re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,159}", item["id"])
        and urlsplit(item["original_url"]).scheme in ("http", "https")
        and urlsplit(item["original_url"]).hostname,
        "source_identity",
    )
    for field in ("related", "images", "attachments", "package_ids", "originals"):
        require(isinstance(item.get(field), list), "source_missing")
    require(item["original_url"] in item["originals"], "source_missing")
    require(
        all(
            urlsplit(url).scheme in ("https", "http")
            and urlsplit(url).hostname
            and urlsplit(url).username is None
            for url in item["originals"]
        )
        and len(item["originals"]) == len(set(item["originals"])),
        "source_links",
    )
    require(
        instant(item["first_published"]) <= instant(item["updated_at"])
        and type(item["order"]) is int
        and item["order"] >= 0,
        "publication_order",
    )
    editions = item["editions"]
    require("ko" in editions and editions.keys() <= set(SUPPORTED_LANGUAGES), "locale_inventory")
    paths = set()
    for lang, edition in editions.items():
        present(edition, "revision title description body path", "translation_missing")
        require(
            edition["status"] in ("original", "approved")
            and (edition["status"] != "original" or lang == item["original_language"])
            and edition["source_sha256"] == item["source_sha256"]
            and edition["translation_revision"] == item["translation_revision"],
            "translation_unapproved",
        )
        path = edition["path"]
        require(
            path.startswith("/")
            and not path.startswith("//")
            and not any(c in path for c in ("#", "\\", ".."))
            and path not in paths,
            "canonical_duplicate",
        )
        paths.add(path)


def inspect_collection(receipt, expected_digest):
    """Read Goal 7-C v1 as evidence only. This version cannot authorize a promotion."""
    require(
        receipt["schema"] == "sg.r.collection.receipt.v1" and sha(receipt) == expected_digest,
        "receipt_hash_mismatch",
    )
    kind = receipt["job_type"]
    require(
        kind in {"r.package", "r.social", "r.community", "r.digest", "youtube.availability"}
        and receipt["workflow"] == JOBS[kind]["workflow"],
        "wrong_parent",
    )
    require(
        receipt["mode"] == "fixture"
        and receipt["environment"] == "isolated"
        and receipt["authority"] == "local_fixture_only"
        and receipt["state"] == "fixture_verified"
        and all(receipt[k] is True for k in ("received", "integrity", "normalized", "verified"))
        and receipt["load"] == "acknowledged"
        and receipt["outbox"] == "clear"
        and receipt["verified_checkpoint"] == receipt["checkpoint"],
        "parent_verification_failed",
    )
    require(
        all(
            hexadecimal(receipt[k])
            for k in ("source_revision", "source_digest", "lineage_hash", "result_hash", "checkpoint")
        )
        and all(
            UUID(receipt[k]).version == 7 for k in ("execution_id", "receipt_id", "capture_id", "batch_id")
        )
        and hexadecimal(receipt["revision"], 40)
        and receipt["job_id"]
        == operation_key(
            kind, "fixture", receipt["scheduled_at"], receipt["scope"], "isolated", receipt["revision"]
        )
        and instant(receipt["scheduled_at"]) <= instant(receipt["source_observed_at"])
        and instant(receipt["watermark"]) <= instant(receipt["source_observed_at"])
        and instant(receipt["captured_at"]) <= instant(receipt["verified_at"]),
        "parent_identity",
    )
    require(
        receipt["eligible_for_7d"] is False
        and receipt["eligible_for_19"] is False
        and receipt["generation"] is None
        and receipt["publication"] == "blocked"
        and receipt["promotion"] == "fixture_only"
        and receipt["cdn_candidate"] == "blocked"
        and receipt["owner_generation"] is None
        and receipt["served_generation"] is None,
        "unexpected_eligibility",
    )
    return {
        "state": "blocked",
        "reason": "fixture_not_eligible",
        "receipt_sha256": expected_digest,
        **{
            k: receipt[k]
            for k in (
                "workflow",
                "job_type",
                "job_id",
                "execution_id",
                "source_revision",
                "scope",
                "verified_checkpoint",
                "watermark",
                "source_observed_at",
                "verified_at",
                "layer",
                "eligible_for_7d",
                "eligible_for_19",
            )
        },
    }


def validate_receipt(plan, receipt, item):
    area = plan["area"]
    parent = receipt["job_type"]
    require(
        parent in PARENTS[area]
        and receipt["workflow"] == JOBS[parent]["workflow"]
        and hexadecimal(receipt["job_id"]),
        "wrong_parent",
    )
    present(
        receipt,
        "run_id scope checkpoint watermark capture_id transform_revision generation",
        "parent_incomplete",
    )
    require(
        receipt["schema"] == "sg.r.followup.fixture.v1"
        and receipt["environment"] == "isolated"
        and receipt["followup"] is True
        and receipt["completed"] is True
        and receipt["layer"] == "L2"
        and receipt["outbox"] == "clear"
        and receipt["verified_checkpoint"] == receipt["checkpoint"]
        and hexadecimal(receipt["revision"], 40),
        "parent_incomplete",
    )
    require(
        receipt["source_revision"] == plan["source_revision"] and hexadecimal(plan["source_revision"]),
        "source_revision_changed",
    )
    require(
        receipt["scope"] == plan["scope"]
        and receipt["run_id"] == plan["run_id"]
        and receipt["generation"] == plan["generation"]
        and receipt["job_id"] == plan["parent_job_id"],
        "parent_identity",
    )
    require(
        all(
            receipt.get(k) is True
            for k in (
                "received",
                "normalized",
                "loaded",
                "load_verified",
                "integrity_verified",
                "rights_verified",
                "deduplicated",
            )
        ),
        "parent_verification_failed",
    )
    require(
        hexadecimal(receipt["source_sha256"])
        and hexadecimal(receipt["load_receipt_sha256"])
        and hexadecimal(receipt["artifact_sha256"])
        and receipt["artifact_sha256"] == plan["artifact_sha256"],
        "artifact_mismatch",
    )
    require(
        instant(receipt["watermark"])
        <= instant(receipt["source_observed_at"])
        <= instant(receipt["verified_at"])
        <= instant(plan["generated_at"])
        <= instant(plan["observed_at"])
        < instant(receipt["valid_until"]),
        "stale_parent",
    )
    require(plan["receipt_sha256"] == sha(receipt), "receipt_hash_mismatch")
    if area == "admin":
        require(receipt["snapshot_needed"] is True, "snapshot_not_needed")
        require(parent != "r.cdn" or receipt.get("delivery_verified") is True, "cdn_unconfirmed")
    else:
        require(receipt["artifact_sha256"] == sha(item), "artifact_mismatch")
        validate_item(item)
        require(instant(item["updated_at"]) <= instant(plan["generated_at"]), "future_item")
        require(
            item["source_sha256"] == receipt["source_sha256"]
            and item["id"] == plan["content_id"]
            and item["external_id"] == receipt["external_id"]
            and item["source_id"] == receipt["source_id"],
            "lineage_mismatch",
        )


def snapshot(previous, receipt, generated_at):
    # Retain unrelated rows (including historical excluded pipelines), never fetch jobs.
    expect = "web-r.admin-pipelines.snapshot.v1"
    # Existing monitor.format_time emits offset-free KST.
    stamp = previous["generated_at"]
    if re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", stamp):
        previous_at = datetime.fromisoformat(stamp).replace(tzinfo=KST)
    else:
        previous_at = instant(stamp)
    require(previous["schema"] == expect and previous_at <= instant(generated_at), "snapshot_stale")
    definition = next(
        p
        for p in monitor.PIPELINES
        if p["workflow_file"]
        == {
            "r.package": "r-project-package.yml",
            "r.social": "r-project-social.yml",
            "r.community": "r-project-community.yml",
            "r.digest": "r-project-community-digest.yml",
            "r.cdn": "r-project-cdn.yml",
        }[receipt["job_type"]]
    )
    rows = {r["key"]: r for r in previous["pipelines"]}
    require(len(rows) == len(previous["pipelines"]), "snapshot_duplicate")
    key = definition["key"]
    run = receipt["run_id"]
    require(
        str(rows.get(key, {}).get("run_id")) != run
        and not any(
            row.get("key") == key and str(row.get("run_id")) == run for row in previous["recent_runs"]
        ),
        "snapshot_already_present",
    )
    if rows.get(key, {}).get("watermark"):
        require(instant(rows[key]["watermark"]) <= instant(receipt["watermark"]), "snapshot_stale")
    row = {k: v for k, v in definition.items() if k != "stages"}
    row.update(
        run_id=run,
        head_sha=receipt["revision"],
        source_revision=receipt["source_revision"],
        status="success",
        conclusion="success",
        updated_at=generated_at,
        watermark=receipt["watermark"],
        generation=receipt["generation"],
        receipt_sha256=sha(receipt),
        stages=[],
    )
    rows[key] = row
    pipelines = list(rows.values())
    return {
        **previous,
        "generated_at": generated_at,
        "snapshot_source": "isolated",
        "pipelines": pipelines,
        "recent_runs": [row, *previous["recent_runs"][:49]],
        "summary": monitor.summary(pipelines, previous["outputs"], previous["warnings"]),
    }


def documents(area, item, receipt, generated_at):
    if area == "admin":
        return {monitor.SNAPSHOT_PATH: snapshot(item, receipt, generated_at)}
    index = ROOTS[area][0]
    identity = item["id"]
    common = {"language": "ko", "generated_at": generated_at}
    encrypt = community.encrypt_document if area == "community" else ecosystem.encrypt_document
    docs = {}

    def put(path, plain, uid=""):
        docs[path] = encrypt(plain, FIXTURE_KEY, path, "ko", uid)

    # This fixture inventory contains exactly one approved entity. Never substitute it for a live catalog.
    edition = item["editions"]["ko"]
    entry = {
        "lineage": item,
        "title": edition["title"],
        "content": edition["body"],
        "uuid": identity,
        "published_at": item["first_published"],
    }
    if area == "packages":
        name = identity.lower()
        path = packages.package_detail_path("ko", identity)
        repository = item["source_id"]
        catalog_key = repository.lower() + "|" + name
        profile = {
            "key": catalog_key,
            "repository": repository,
            "package_name": identity,
            "latest_version": item["revision"],
            "path": path,
            "title": entry["title"],
        }
        catalog = {catalog_key: profile}
        versions = {catalog_key: [{"repository": repository, "package_version": item["revision"]}]}
        payload = packages.build_package_detail_payloads(
            {name: {"source_profiles": [{**profile, **entry}]}},
            {name: path},
            {name: versions[catalog_key]},
            {group: {} for group in packages.package_detail_queries()},
        )[name]
        put(path, payload, identity)
        put(index, {**common, "schema": packages.PACKAGE_MANIFEST_SCHEMA, "packages": catalog, "news": {}})
        put(ROOTS[area][1], {**common, "schema": packages.PACKAGE_VERSIONS_SCHEMA, "versions": versions})
        registry_docs, _ = packages.build_package_registry_v2(
            **common,
            key=FIXTURE_KEY,
            shard_count=16,
            packages=catalog,
            versions_by_key=versions,
            detail_paths_by_package={name: path},
            news_manifest={},
            news_document_metadata={},
            detail_document_metadata={name: packages.document_metadata(path, docs[path])},
        )
        docs.update(registry_docs)
    elif area == "contents":
        items = {}
        payload = {"schema": ecosystem.CONTENT_SCHEMA, "kind": "article", "article": entry}
        ecosystem.register_payload(
            {},
            items,
            identity,
            "article",
            "ko",
            item["first_published"],
            payload,
            {"source_id": item["source_id"]},
        )
        put(items[identity]["path"], payload, identity)
        put(index, {**common, "schema": ecosystem.MANIFEST_SCHEMA, "items": items})
    else:
        path = community.community_payload_path("ko", "digest", identity, item["first_published"])
        items = {identity: {**entry, "path": path}}
        proof = community.community_generation_proof(receipt["generation"], items, [item])
        put(index, {**common, **proof, "schema": community.GENERATION_MANIFEST_SCHEMA, "items": items})
        put(path, {"schema": community.CONTENT_SCHEMA, "item": entry}, identity)
        put(ROOTS[area][1], {**common, "schema": community.WORKSHOP_MANIFEST_SCHEMA, "items": {}})
        docs["community/ko/generation-proof.json"] = proof
    return docs


def build(plan, receipt, item):
    area = plan["area"]
    require(
        plan["environment"] == "isolated"
        and plan["synthetic"] is True
        and plan["job_type"] == TASK[area]
        and hexadecimal(plan["generator_revision"], 40),
        "isolated_only",
    )
    validate_receipt(plan, receipt, item)
    try:
        # Stable object order even if the owner reserializes the handoff.
        docs = documents(area, json.loads(canonical(item)), receipt, plan["generated_at"])
    except Blocked:
        raise
    except (SystemExit, ValueError, TypeError, KeyError) as exc:
        raise Blocked("candidate_generation_failed") from exc
    files = {path: packages.encoded_document_bytes(doc) for path, doc in sorted(docs.items())}
    entries = {
        p: {"sha256": sha(b), "bytes": len(b), "schema": docs[p]["schema"], "mime_type": "application/json"}
        for p, b in files.items()
    }
    manifest = {
        "schema": "sg.r.private.candidate.v1",
        "environment": "isolated",
        "synthetic": True,
        "area": area,
        "layer": "L3_candidate",
        "item_sha256": sha(item),
        "generation": receipt["generation"],
        "previous_good": plan["previous_good"],
        "generator_revision": plan["generator_revision"],
        "generated_at": plan["generated_at"],
        "lineage": receipt,
        "receipt_sha256": sha(receipt),
        "files": entries,
        "consumer": {"contract": "web-r-" + area, "roots": list(ROOTS[area]), "production_compatible": False},
    }
    if area != "admin":
        manifest["content_id"] = item["id"]
    return {**manifest, "generation_id": sha(manifest)}, files


def verify(manifest, files):
    require(
        manifest["generation_id"] == sha({k: v for k, v in manifest.items() if k != "generation_id"}),
        "manifest_hash",
    )
    entries = manifest["files"]
    area = manifest["area"]
    require(set(ROOTS[area]) <= files.keys() and entries.keys() == files.keys(), "manifest_files")
    decoded = {}
    for path, data in files.items():
        entry = entries[path]
        require(entry["bytes"] == len(data) and entry["sha256"] == sha(data), "manifest_bytes")
        doc = json.loads(data)
        require(doc["schema"] == entry["schema"], "manifest_schema")
        if "ciphertext" in doc:
            expected = community.ENCRYPTED_SCHEMA if area == "community" else ecosystem.ENCRYPTED_SCHEMA
            require(
                doc["schema"] == expected and doc["path"] == path and doc["language"] == "ko",
                "consumer_schema",
            )
            if area == "community":
                raw = decrypt_document(data, FIXTURE_KEY, path, "ko", 16 * 1024**2)
            else:

                def decode(text):
                    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))

                raw = ecosystem.AESGCM(FIXTURE_KEY).decrypt(
                    decode(doc["nonce"]), decode(doc["ciphertext"]), path.encode()
                )
                if doc.get("compression") == "gzip":
                    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
                        raw = stream.read(16 * 1024**2 + 1)
                    require(len(raw) <= 16 * 1024**2, "decoded_size")
            decoded[path] = json.loads(raw)
        else:
            decoded[path] = doc
    root = decoded[ROOTS[area][0]]
    if area == "admin":
        require(
            root["schema"] == "web-r.admin-pipelines.snapshot.v1"
            and root["recent_runs"][0]["receipt_sha256"] == manifest["receipt_sha256"],
            "snapshot_readback",
        )
        return
    uid = manifest["content_id"]
    if area == "packages":
        catalog_key = manifest["lineage"]["source_id"].lower() + "|" + uid.lower()
        path = root["packages"][catalog_key]["path"]
        entry = decoded[path]["detail"]["profile"]
        require(entry["key"] == catalog_key and entry["package_name"] == uid, "package_identity")
        registry_doc = decoded[ROOTS[area][2]]
        require(registry_doc["schema"] == packages.PACKAGE_REGISTRY_SCHEMA, "package_registry")
        for kind in packages.PACKAGE_SHARD_SCHEMAS:
            for shard in registry_doc[kind + "_shards"]:
                require(sha(files[shard["path"]]) == shard["manifest_digest"], "package_shard")
    else:
        path = root["items"][uid]["path"]
        entry = decoded[path]["item" if area == "community" else "article"]
        if area == "community":
            proof = community.community_generation_proof(
                manifest["generation"], root["items"], [entry["lineage"]]
            )
            require(
                decoded["community/ko/generation-proof.json"] == proof
                and root["items"][uid] == {**entry, "path": path}
                and all(root[k] == v for k, v in proof.items() if k != "schema"),
                "generation_proof",
            )
    require(
        entry["uuid"] == uid
        and sha(entry["lineage"]) == manifest["item_sha256"]
        and entry["title"] == entry["lineage"]["editions"]["ko"]["title"]
        and entry["content"] == entry["lineage"]["editions"]["ko"]["body"],
        "decoded_lineage",
    )
