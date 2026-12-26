"""Metadata-only inputs and lineage for the isolated R collection owner."""

import hashlib
import json
import re
import subprocess
from collections import Counter
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from uuid import UUID
from zoneinfo import ZoneInfo

import yaml
from collection_jobs import KST
from owned_publication import canonical
from r_ecosystem_locales import SUPPORTED_LANGUAGES

PACKAGE = "r.package"
SOCIAL = "r.social"
COMMUNITY = "r.community"
DIGEST = "r.digest"
AVAILABILITY = "youtube.availability"
VIDEO = "youtube"
RAW = "Data_R_Community_Raw."
TARGETS = {
    PACKAGE: "Data_R_Package_Raw.r_package_event_raw",
    COMMUNITY: RAW + "r_community_event_raw",
    DIGEST: "Data_R_Community_Service.r_community_daily_digest",
    VIDEO: RAW + "r_youtube_event_raw",
    "r-bloggers": RAW + "r_blogger_article_raw",
    "R_Foundation": RAW + "mastodon_status_raw",
}
DIGEST_TYPES = {"community_forum", "qna_feed", "social_tag", "fediverse_group", "organization_social"}
MEDICAL = {
    "librarians",
    "research",
    "bioinformatics",
    "labrats",
    "AskAcademia",
    "medicine",
    "pharmacy",
    "DataHoarder",
    "healthIT",
}
MEDICAL_TOPIC = re.compile(
    r"PubMed|MEDLINE|PubMed Central|\bPMC\b|\bNCBI\b|\bNLM\b|E[- ]utilities|\bEntrez\b|literature search|"
    r"literature review|systematic review|scoping review|search strateg|evidence synthesis|biomedical literature|"
    r"medical librarian|clinical literature|database search",
    re.IGNORECASE,
)
COMMON = {
    "native_uuid",
    "source_version",
    "source_id",
    "external_id",
    "canonical_url",
    "source_url",
    "language",
    "title",
    "summary",
    "author",
    "published_at",
    "updated_at",
    "translations",
}
EVENT_FIELDS = {"start", "end", "timezone", "venue", "format", "url", "status"}
EXTRA = {
    PACKAGE: {"dcf", "channel", "archive_state", "references", "downloads"},
    SOCIAL: set(),
    COMMUNITY: {"event", "packages", "related"},
    AVAILABILITY: {"response_id", "failure", "restriction", "status"},
}


def digest(value):
    return hashlib.sha256(value if isinstance(value, bytes) else canonical(value)).hexdigest()


def require(condition):
    if not condition:
        raise ValueError("invalid collection evidence")


def stamp(value):
    t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(t.utcoffset() is not None)
    return t.astimezone(KST)


def url(value):
    u = urlsplit(value)
    require(
        u.scheme in ("http", "https")
        and u.hostname
        and u.username is None
        and not re.search(r"[\s\\]", value)
    )
    return u


@lru_cache(maxsize=1)
def sources():
    path = Path(__file__).resolve().parents[1] / "config/r_sources.yaml"
    return {s["id"]: s for s in yaml.safe_load(path.read_bytes())["sources"] if s.get("enabled", True)}


def native(binary, kind, rows):
    # Only the preinstalled owner binary can be selected. Never invoke a fetch
    # command, pass credentials or accept flags from a source or an MCP caller.
    result = subprocess.run(
        [str(binary), "collection-evidence"],
        input=canonical({"job_type": kind, "rows": rows}),
        env={},
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=30,
        check=True,
    )
    return json.loads(result.stdout)


def event_fields(event):
    require(set(event) == EVENT_FIELDS and event["status"] in {"scheduled", "changed", "cancelled", "ended"})
    require(event["format"] in {"online", "offline", "hybrid", "unknown"})
    url(event["url"])
    require(isinstance(event["venue"], str))
    if event["status"] in {"scheduled", "changed", "ended"}:
        require(event["start"])
    zone = ZoneInfo(event["timezone"])
    for key in ("start", "end"):
        if event[key]:
            instant = stamp(event[key])
            require(
                instant.astimezone(zone).utcoffset()
                == datetime.fromisoformat(event[key].replace("Z", "+00:00")).utcoffset()
            )
    if event["start"] and event["end"]:
        require(stamp(event["start"]) <= stamp(event["end"]))


def translation_queue(row, revision):
    result = {}
    for lang, tr in row.get("translations", {}).items():
        require(lang in SUPPORTED_LANGUAGES and lang != row["language"])
        require(
            set(tr) == {"revision", "source_revision", "validation"}
            and tr["validation"] in {"pending", "verified", "rejected"}
            and all(re.fullmatch("[a-f0-9]{64}", tr[k]) for k in ("source_revision", "revision"))
        )
        result[lang] = {**tr, "stale": tr["source_revision"] != revision}
    return {
        "source_revision": revision,
        "reviews": result,
        "pending": [
            lang
            for lang in SUPPORTED_LANGUAGES
            if lang != row["language"]
            and (lang not in result or result[lang]["stale"] or result[lang]["validation"] != "verified")
        ],
    }


def validate(kind, row, observed):
    require(set(row) <= COMMON | EXTRA[kind])
    for k in ("source_id", "canonical_url", "source_url", "language"):
        require(isinstance(row[k], str) and row[k].strip())
    provider = row["source_id"]
    link = url(row["canonical_url"])
    url(row["source_url"])
    for k in COMMON - {"translations"}:
        require(row.get(k) is None or isinstance(row[k], str))
    if "native_uuid" in row:
        require(str(UUID(row["native_uuid"])) == row["native_uuid"])
    for k in ("published_at", "updated_at"):
        if row.get(k):
            require(stamp(row[k]) <= observed)
    if kind == PACKAGE:
        channel = row["channel"]
        require(
            (provider == "CRAN" and channel == "CRAN")
            or (provider == "R-universe" and channel in {"ropensci", "tidyverse"})
            or (
                provider == "Bioconductor"
                and re.fullmatch("(release|devel)/(bioc|data/annotation|data/experiment|workflows)", channel)
            )
        )
        require("external_id" not in row and isinstance(row["dcf"], str))
        require(row.get("archive_state") in {None, "explicitly_archived", "listed", "unknown"})
        for ref in row.get("references", []):
            url(ref)
        if "downloads" in row:
            require(type(row["downloads"]) is int and row["downloads"] >= 0)
        return
    require(row["external_id"].strip())
    if kind == COMMUNITY:
        require(provider in sources())
        if row.get("event") is not None:
            event_fields(row["event"])
        for k in ("packages", "related"):
            require(isinstance(row.get(k, []), list) and all(isinstance(x, str) for x in row.get(k, [])))
    else:
        require(provider in {VIDEO, "r-bloggers", "R_Foundation"})
        if provider == VIDEO:
            require(
                link.hostname in {"youtube.com", "www.youtube.com"}
                and link.path == "/watch"
                and parse_qs(link.query).get("v") == [row["external_id"]]
            )
        if kind == AVAILABILITY:
            require(
                provider == VIDEO
                and row.get("failure") in {None, "temporary"}
                and row.get("restriction") in {None, "region", "access"}
                and isinstance(row.get("status", {}), dict)
                and all(isinstance(v, str) for v in row.get("status", {}).values())
                and set(row.get("status", {})) <= {"privacyStatus", "uploadStatus"}
            )
    if kind != AVAILABILITY:
        require(row["title"].strip())


def normalize(binary, kind, rows, observed, previous):
    """previous(key) reads only the most recent verified version, never staged data."""
    require(0 < len(rows) <= (30 if kind == AVAILABILITY else 1000))
    if kind == SOCIAL:
        counts = Counter(r["source_id"] for r in rows)
        require(counts["r-bloggers"] <= 10 and counts["R_Foundation"] <= 20 and counts[VIDEO] <= 20)
    for row in rows:
        validate(kind, row, observed)
    items, canonical_keys = {}, {}
    duplicates = 0
    inputs = [{k: v for k, v in r.items() if k != "translations"} for r in rows]
    for row, raw, extra in zip(rows, inputs, native(binary, kind, inputs), strict=True):
        provider = raw["source_id"]
        record = {**raw, **extra}
        if kind == PACKAGE:
            metadata = record["metadata"]
            record.pop("dcf")
            record["external_id"] = metadata["package"]
            record["title"] = metadata.get("title", "")
            record["summary"] = metadata.get("description", "")
            record["author"] = metadata.get("author", "")
        if kind == COMMUNITY:
            spec = sources()[provider]
            record.update(
                source_name=spec["name"], source_type=spec["source_type"], platform=spec["platform"]
            )
        identity = [kind, provider, raw.get("channel"), record["external_id"]]
        entity = digest(identity)
        old = previous(entity)
        version = record.get("metadata", {}).get("version")
        if old and old.get("native_uuid"):
            require(raw.get("native_uuid", old["native_uuid"]) == old["native_uuid"])
            record["native_uuid"] = old["native_uuid"]
        if version:
            record["version_id"] = digest([entity, version])
            known_version = previous(record["version_id"])
            if known_version:
                old = known_version
        if kind == AVAILABILITY:
            original = previous(digest([SOCIAL, provider, None, record["external_id"]]))
            require(original and all(original[k] == record[k] for k in ("canonical_url", "source_url")))
            if original.get("native_uuid"):
                require(record.get("native_uuid", original["native_uuid"]) == original["native_uuid"])
                record["native_uuid"] = original["native_uuid"]
            record["video_source_revision"] = original["source_revision"]
            state = record["observation"]
            decision = {"private": False, "deleted": False, "public": True}.get(state)
            record["active"] = old.get("active") if decision is None and old else decision
            record["visibility"] = "retain" if decision is None else "activate" if decision else "withdraw"
        if kind == COMMUNITY and old and old.get("event") and not record.get("event"):
            raise ValueError("incomplete event revision")
        revision = digest(
            {
                k: v
                for k, v in record.items()
                if k not in {"collector_payload_hash", "dedup_key", "visibility", "active"}
            }
        )
        change = "new"
        if old:
            change = "unchanged" if old["source_revision"] == revision else "metadata"
            if version and version != old["metadata"]["version"]:
                change = "version"
            if record.get("event") and old.get("event"):
                if record["event"]["status"] == "cancelled":
                    change = "cancelled"
                elif any(old["event"][k] != record["event"][k] for k in ("start", "end", "timezone")):
                    change = "rescheduled"
        record.update(
            entity=entity,
            source_revision=revision,
            change=change,
            target=TARGETS[kind if kind in (COMMUNITY, PACKAGE) else provider],
        )
        if kind != AVAILABILITY:
            prior = old.get("translation", {}).get("reviews", {}) if old else {}
            translations = {
                lang: {k: v for k, v in review.items() if k != "stale"} for lang, review in prior.items()
            }
            record["translation"] = translation_queue(
                {**row, "translations": {**translations, **row.get("translations", {})}}, revision
            )
            record["translation"].update(
                family=kind,
                id=record["external_id"],
                source_language=record["language"],
                source_version=record.get("source_version") or version or revision,
                fields=[k for k in ("title", "summary") if record.get(k)],
                source_url=record["source_url"],
                original_url=record["canonical_url"],
                owner_generation=None,
                canonical_path=None,
                access="held",
            )
        if kind == COMMUNITY or "url_hash" in extra:
            alias = canonical_keys.setdefault(extra.get("dedup_key") or extra["url_hash"], entity)
            if alias != entity:
                record["duplicate_of"] = alias
        key = (entity, version)
        if key in items:
            require(items[key] == record)
            duplicates += 1
            continue
        if "duplicate_of" in record:
            duplicates += 1
        items[key] = record
    return list(items.values()), {"duplicates": duplicates}


def eligible(row):
    source = row["source_id"]
    if source == "mastodon:group:rstats" or row["source_type"] not in DIGEST_TYPES:
        return False
    if "pubmed" in row["source_name"].lower() or source in {"reddit:r/" + s for s in MEDICAL}:
        text = "\n".join(row.get(k) or "" for k in ("title", "summary", "canonical_url"))
        return "MeSH" in text or bool(MEDICAL_TOPIC.search(text))
    return True


def derive(binary, parents, observed, generated, previous):
    # Mirrors fetchCommunityDigestSourceRows and groupCommunityDigestRows.
    start = observed.date() - timedelta(days=7)
    selected, refs, stats = [], {}, Counter()
    for source, collected in parents:
        published = stamp(source["published_at"]) if source.get("published_at") else None
        day = (published or collected).date()
        if not (start <= day <= observed.date()) or not eligible(source):
            stats["excluded"] += 1
            continue
        external = source["external_id"]
        require(external not in refs)
        refs[external] = {
            k: source[k]
            for k in (
                "external_id",
                "source_id",
                "source_revision",
                "canonical_url",
                "source_url",
                "published_at",
                "language",
                "entity",
                "event_id",
                "native_uuid",
            )
            if k in source
        }
        item = {
            k: source.get(k)
            for k in (
                "external_id",
                "source_id",
                "source_type",
                "source_name",
                "platform",
                "canonical_url",
                "source_url",
                "title",
                "author",
                "summary",
            )
        }
        selected.append(
            dict(
                item,
                digest_date=day.isoformat(),
                published_at_text=published.isoformat() if published else "",
                collected_at_text=collected.isoformat(),
            )
        )
    selected.sort(
        key=lambda r: (
            -stamp(r["digest_date"] + "T00:00:00+09:00").timestamp(),
            r["source_type"],
            r["source_id"],
            -stamp(r["published_at_text"]).timestamp() if r["published_at_text"] else 0,
            -stamp(r["collected_at_text"]).timestamp(),
            r["title"],
            r["external_id"],
        )
    )
    drafts = []
    groups = native(binary, DIGEST, selected) if selected else []
    stats["deduplicated_or_capped"] = len(selected) - sum(len(g["Items"]) for g in groups)
    for g in groups:
        if previous(g["DigestID"]):
            stats["already_exists"] += 1
            continue
        origins = [refs[i["external_id"]] for i in g["Items"]]
        drafts.append(
            {
                "entity": g["DigestID"],
                "digest_uuid": g["DigestUUID"],
                "period": g["DigestDate"],
                "source_id": g["SourceID"],
                "source_revision": digest(origins),
                "sources": origins,
                "generation_revision": digest([g["DigestID"], origins, "digest-plan-v1"]),
                "generated_at": generated,
                "validation": "linked",
                "translation": "pending",
                "approval": "unapproved",
                "target": TARGETS[DIGEST],
            }
        )
    return drafts, dict(stats)
