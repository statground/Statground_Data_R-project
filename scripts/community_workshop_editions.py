"""Validate and retain published Workshop editions tied to the source event."""

from hashlib import sha256
from html.parser import HTMLParser
import re
from urllib.parse import urlsplit

from owned_publication import Blocked
from owned_publication_workers import exact_repo, source_file
from r_ecosystem_locales import SUPPORTED_LANGUAGES


EDITION_FIELDS = {
    "title": (512, True),
    "subtitle": (1024, False),
    "summary": (4096, True),
    "cover_alt": (1024, False),
}
SOURCE_FIELDS = (
    "uuid", "title", "subtitle", "summary", "description", "cover_image_path",
    "cover_image_url", "cover_image_alt", "source_url",
)
# Go strings.TrimSpace uses Unicode White_Space.
SOURCE_SPACE = "\t\n\v\f\r \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
BODY_TAGS = frozenset({"a", "p", "br", "hr", "strong", "em", "h1", "h2", "h3", "h4", "h5", "h6",
                       "pre", "code", "blockquote", "ol", "ul", "li"})


def workshop_edition_source(item):
    return sha256("\x00".join(item.get(field, "").strip(SOURCE_SPACE) for field in SOURCE_FIELDS).encode()).hexdigest()


class WorkshopBody(HTMLParser):
    def handle_starttag(self, tag, attrs):
        if tag not in BODY_TAGS:
            raise ValueError("Workshop edition body has an unsupported element")
        if not attrs:
            return
        if tag != "a" or len(attrs) != 1 or attrs[0][0] != "href" or not attrs[0][1]:
            raise ValueError("Workshop edition body has an unsupported attribute")
        url = urlsplit(attrs[0][1])
        if url.scheme not in {"http", "https"} or not url.hostname or url.username is not None:
            raise ValueError("Workshop edition body has an invalid link")

    def handle_endtag(self, tag):
        self.handle_starttag(tag, [])

    def handle_comment(self, data):
        raise ValueError("Workshop edition body has an unsupported token")

    handle_decl = handle_pi = unknown_decl = handle_comment


def validate_workshop_editions(item):
    editions = item["editions"]
    if (item.get("active") is not True or not item.get("uuid", "").strip(SOURCE_SPACE)
            or not isinstance(editions, dict) or set(editions) != {"source_sha256", "variants"}
            or editions["source_sha256"] != workshop_edition_source(item)
            or not isinstance(editions["variants"], dict) or set(editions["variants"]) != set(SUPPORTED_LANGUAGES)):
        raise ValueError("Workshop editions must match the active source and all supported languages")
    requires_cover_alt = bool(item.get("cover_image_alt", "").strip(SOURCE_SPACE))
    for row in editions["variants"].values():
        if not isinstance(row, dict) or row.keys() - (EDITION_FIELDS.keys() | {"description"}):
            raise ValueError("Workshop edition fields differ from the runtime contract")
        for field, (limit, required) in EDITION_FIELDS.items():
            value = row.get(field, "")
            if (not isinstance(value, str) or len(value.encode()) > limit or any(c in value for c in "<>\x00")
                    or (required or field == "cover_alt" and requires_cover_alt) and not value.strip(SOURCE_SPACE)):
                raise ValueError("Workshop edition has an invalid text field")
        body = row.get("description")
        if not isinstance(body, str) or not body.strip(SOURCE_SPACE) or "\x00" in body or len(body.encode()) > 32 << 10:
            raise ValueError("Workshop edition has an invalid body")
        parser = WorkshopBody()
        parser.feed(body)
        parser.close()


def retain_workshop_editions(root, key, parent, current):
    from community_locale_cdn import PARENT_BASE
    from export_community_cdn import WORKSHOP_CONTENT_SCHEMA, WORKSHOP_MANIFEST_SCHEMA
    from verify_community_generation_cdn import WORKSHOP_PATH_RE, decrypt_workshop, validate_typed_fields

    base = PARENT_BASE.fullmatch(parent.get("cdn_base_url", ""))
    if base is None or parent.get("complete") is not True:
        raise Blocked("workshop_edition_parent_authority")
    revision = base[1]
    exact_repo(root, "statground/web-r_CDN2_community", revision)
    index_path = "community/ko/workshop/index.json"
    previous = decrypt_workshop(source_file(root, revision, index_path), key, index_path)
    previous_items = previous.get("items")
    if (previous.get("schema") != WORKSHOP_MANIFEST_SCHEMA or previous.get("language") != "ko"
            or not re.fullmatch(r"[0-9a-f]{64}", str(previous.get("catalog_token", "")))
            or not isinstance(previous_items, dict) or not previous_items):
        raise Blocked("workshop_edition_parent_manifest")

    retained, changed, removed = 0, 0, 0
    for identity, before in previous_items.items():
        if not isinstance(before, dict) or before.get("uuid") != identity:
            raise Blocked("workshop_edition_parent_identity")
        if "editions" not in before:
            continue
        validate_typed_fields(before)
        validate_workshop_editions(before)
        after = current.get(identity)
        if after is None or after.get("active") is not True:
            removed += 1
            continue
        if (any(before.get(field) != after.get(field) for field in ("uuid", "slug", "board_key"))
                or workshop_edition_source(after) != before["editions"]["source_sha256"]):
            changed += 1
            continue
        path = before.get("path", "")
        if not WORKSHOP_PATH_RE.fullmatch(path):
            raise Blocked("workshop_edition_parent_detail_path")
        detail = decrypt_workshop(source_file(root, revision, path), key, path)
        validate_typed_fields(detail.get("workshop"))
        if detail.get("schema") != WORKSHOP_CONTENT_SCHEMA or detail.get("workshop") != before:
            raise Blocked("workshop_edition_parent_detail")
        after["editions"] = before["editions"]
        retained += 1
    return {"workshop_edition_retained_count": retained, "workshop_edition_changed_count": changed,
            "workshop_edition_removed_count": removed}
