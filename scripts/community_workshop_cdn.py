"""Project authorized Workshop cover updates and retain live covers on re-export."""

from pathlib import Path
import re
from urllib.request import Request, urlopen

from community_workshop_cover_assets import WORKSHOP_COVER_DIR, WORKSHOP_COVER_PATH, read_cover, validate_cover
from owned_publication import Blocked, HEX, matches, strict_json
from owned_publication_workers import source_file
from qualify_webr_community_locales import PUBLIC_ORIGINS


COVER_URL = re.compile(
    r"https://cdn[.]jsdelivr[.]net/gh/statground/web-r_CDN2_community@[0-9a-f]{40}/(.+)"
)
MAX_CATALOG_BYTES = 8 * 1024 * 1024


def live_covers(origin):
    url = origin + "/workshop/ajax_list/"
    request = Request(url, headers={"Accept": "application/json"})
    with urlopen(request, timeout=10) as response:
        authority = response.headers.get("X-Webr-Publication-Authority-Community", "")
        if (response.status != 200 or response.geturl() != url or not matches(HEX, authority)
                or response.headers.get("X-Webr-Publication-Phase-Community") != "steady"):
            raise Blocked("workshop_cover_inheritance_authority")
        body = response.read(MAX_CATALOG_BYTES + 1)
    if len(body) > MAX_CATALOG_BYTES:
        raise Blocked("workshop_cover_catalog_size")
    catalog = strict_json(body)
    if (not isinstance(catalog, dict) or catalog.get("ok") is not True
            or catalog.get("complete") is not True or not isinstance(catalog.get("workshops"), list)):
        raise Blocked("workshop_cover_catalog_incomplete")
    covers = {}
    for row in catalog["workshops"]:
        if not isinstance(row, dict) or not isinstance(row.get("cover_image_url", ""), str):
            raise Blocked("workshop_cover_inheritance_descriptor")
        image = COVER_URL.fullmatch(row.get("cover_image_url", ""))
        if image is None or not WORKSHOP_COVER_PATH.fullmatch(image[1]):
            continue
        slug, uuid, alt = row["slug"], row["uuid"], row["cover_image_alt"]
        if (not isinstance(slug, str) or not slug or slug in covers
                or not isinstance(uuid, str) or not uuid or not isinstance(alt, str) or not alt.strip()):
            raise Blocked("workshop_cover_inheritance_descriptor")
        covers[slug] = {"uuid": uuid, "path": image[1], "alt": alt}
    return authority, covers


def workshop_cover_documents(
    root: Path, items, approved, expected_parent=None, *, parent_revision=None, preserve_metadata=False,
):
    if preserve_metadata and (approved or parent_revision is None):
        raise Blocked("workshop_cover_metadata_preservation_scope")
    retained = {}
    if parent_revision is not None or (root / WORKSHOP_COVER_DIR).is_dir():
        authority, retained = live_covers(PUBLIC_ORIGINS[0])
        if ((authority, retained) != live_covers(PUBLIC_ORIGINS[1])
                or expected_parent is not None and authority != expected_parent):
            raise Blocked("workshop_cover_inheritance_parent_changed")

    covers = retained | approved
    if not covers:
        return {}
    items_by_slug = {item["slug"]: item for item in items.values()}
    if len(items_by_slug) != len(items):
        raise Blocked("workshop_cover_ambiguous_identity")
    documents = {}
    for slug, cover in sorted(covers.items()):
        item = items_by_slug.get(slug)
        if (item is None or item["active"] is not True) and slug not in approved:
            continue
        if item is None or item["uuid"] != cover["uuid"] or item["active"] is not True:
            raise Blocked("workshop_cover_existing_identity")
        if slug in approved:
            documents[cover["path"]] = cover["bytes"]
        elif cover["path"] not in documents:
            path = cover["path"]
            if parent_revision is None:
                documents[path] = read_cover(root, path)
            else:
                body = source_file(root, parent_revision, path)
                validate_cover(path, body)
                documents[path] = body
        if preserve_metadata:
            if item.get("cover_image_path") != cover["path"]:
                raise Blocked("workshop_cover_preserved_path_changed")
        else:
            item["cover_image_path"], item["cover_image_alt"] = cover["path"], cover["alt"]
    return documents
