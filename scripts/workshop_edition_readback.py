"""Read the selected Workshop editions from one live TEST editorial generation."""

from concurrent.futures import ThreadPoolExecutor
from html import unescape
from html.parser import HTMLParser
import re
from time import monotonic
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
from xml.etree import ElementTree

from owned_publication import Blocked, HEX, canonical, digest, matches, strict_json
from r_ecosystem_locales import SUPPORTED_LANGUAGES


TESTGO = "https://testgo.web-r.org"
SITEMAP_ORIGIN = "https://www.web-r.org"
SITEMAP = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
ALTERNATE = "{http://www.w3.org/1999/xhtml}link"
SITEMAP_SHARD = re.compile(re.escape(SITEMAP_ORIGIN) + r"(/sitemap_workshop(?:_(?:[2-9]|[1-9][0-9]+))?\.xml)")
CHECKS = ("workshop_locale_list", "workshop_locale_detail", "workshop_locale_seo", "workshop_locale_sitemap")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class WorkshopHead(HTMLParser):
    def __init__(self):
        super().__init__()
        self.title = ""
        self.in_title = False
        self.meta = {}
        self.canonical = []
        self.alternates = {}

    def handle_starttag(self, tag, attrs):
        values = dict(attrs)
        if tag == "title":
            self.in_title = True
        elif tag == "meta":
            self.meta[values.get("name", values.get("property", ""))] = values.get("content", "")
        elif tag == "link" and values.get("rel") == "canonical":
            self.canonical.append(values.get("href"))
        elif tag == "link" and values.get("rel") == "alternate" and "hreflang" in values:
            language = values["hreflang"]
            if language in self.alternates:
                raise Blocked("workshop_edition_testgo_duplicate_alternate")
            self.alternates[language] = values.get("href")

    def handle_endtag(self, tag):
        if tag == "title":
            self.in_title = False

    def handle_data(self, data):
        if self.in_title:
            self.title += data


def checked_response(path, deadline, fields=None):
    url = TESTGO + path
    budget = min(10, deadline - monotonic())
    if budget <= 0:
        raise Blocked("workshop_edition_testgo_deadline")
    request = Request(url, None if fields is None else urlencode(fields).encode(),
                      {"X-Statground-Synthetic-Probe": "true", "Cache-Control": "no-cache"})
    limit = 8 << 20
    try:
        with build_opener(NoRedirect()).open(request, timeout=budget) as reply:
            if reply.status != 200 or reply.geturl() != url:
                raise Blocked("workshop_edition_testgo_response")
            raw = reply.read(limit + 1)
            headers = reply.headers
    except OSError:
        raise Blocked("workshop_edition_testgo_response") from None
    if not raw or len(raw) > limit:
        raise Blocked("workshop_edition_testgo_response_size")
    return headers, raw


def test_generation(headers):
    authority = headers.get("X-Webr-Publication-Authority-Community")
    overlay = headers.get("X-Webr-Test-Editorial-Generation")
    if (headers.get("X-Webr-Publication-Phase-Community") != "steady"
            or not matches(HEX, authority) or not matches(HEX, overlay)):
        raise Blocked("workshop_edition_testgo_authority")
    return authority, overlay


def recheck_workshop_testgo_generation(readback):
    headers, _ = checked_response("/workshop/ajax_list/?lang=ko", monotonic() + 10)
    if test_generation(headers) != (readback.get("generation"), readback.get("workshop_editorial_generation")):
        raise Blocked("workshop_edition_testgo_authority_changed")


def workshop_urls(origin, uid):
    base = f"{origin}/workshop/read/{uid}/"
    return {language: base if language == "ko" else base + f"?lang={language}" for language in SUPPORTED_LANGUAGES}


def sitemap_document(body, element):
    try:
        document = ElementTree.fromstring(body)
    except ElementTree.ParseError:
        raise Blocked("workshop_edition_testgo_sitemap_xml") from None
    if document.tag != SITEMAP + element:
        raise Blocked("workshop_edition_testgo_sitemap_type")
    return document


def check_sitemap(epoch, deadline, editions):
    expected = {url: {**urls, "x-default": urls["ko"]}
                for uid in editions for urls in [workshop_urls(SITEMAP_ORIGIN, uid)] for url in urls.values()}
    headers, body = checked_response("/sitemap_workshop_index.xml", deadline)
    if test_generation(headers) != epoch:
        raise Blocked("workshop_edition_testgo_authority_changed")
    index = sitemap_document(body, "sitemapindex")
    shards = []
    for shard in index.findall(SITEMAP + "sitemap"):
        match = SITEMAP_SHARD.fullmatch(shard.findtext(SITEMAP + "loc", ""))
        if match is None:
            raise Blocked("workshop_edition_testgo_sitemap_child")
        shards.append(match[1])
    if not shards or len(shards) > 100 or len(shards) != len(set(shards)):
        raise Blocked("workshop_edition_testgo_sitemap_children")
    seen = set()
    for path in shards:
        headers, body = checked_response(path, deadline)
        if test_generation(headers) != epoch:
            raise Blocked("workshop_edition_testgo_authority_changed")
        xml = sitemap_document(body, "urlset")
        for entry in xml.findall(SITEMAP + "url"):
            loc = entry.findtext(SITEMAP + "loc")
            if loc in expected:
                links = [(link.get("hreflang"), link.get("href")) for link in entry.findall(ALTERNATE)
                         if link.get("rel") == "alternate"]
                if loc in seen or len(links) != len(expected[loc]) or dict(links) != expected[loc]:
                    raise Blocked("workshop_edition_testgo_sitemap_alternates")
                seen.add(loc)
    if set(expected) != seen:
        raise Blocked("workshop_edition_testgo_sitemap_coverage")


def check_display(row, expected, variant):
    fields = {"title": "title", "subtitle": "subtitle", "summary": "summary", "description": "description", "cover_image_alt": "cover_alt"}
    if (not isinstance(row, dict) or row.get("uuid") != expected["uuid"] or row.get("slug") != expected["slug"]
            or row.get("active") is not True
            or any(row.get(key, "") != variant.get(source, "").strip() for key, source in fields.items()
                   if source != "cover_alt" or variant.get(source))):
        raise Blocked("workshop_edition_testgo_display")


def check_detail(uid, expected, language, epoch, deadline):
    variant = expected["variants"][language]
    headers, raw = checked_response("/workshop/ajax_read/?" + urlencode({"lang": language}), deadline, {"uuid": uid})
    if test_generation(headers) != epoch:
        raise Blocked("workshop_edition_testgo_authority_changed")
    result = strict_json(raw)
    if not isinstance(result, dict) or result.get("ok") is not True:
        raise Blocked("workshop_edition_testgo_detail")
    check_display(result.get("workshop"), expected, variant)

    urls = workshop_urls(TESTGO, uid)
    headers, raw = checked_response(urls[language].removeprefix(TESTGO), deadline)
    if test_generation(headers) != epoch or headers.get("Content-Language") != language:
        raise Blocked("workshop_edition_testgo_authority_changed")
    page = raw.decode()
    head = WorkshopHead()
    head.feed(page)
    title = variant["title"].strip()
    description = " ".join(unescape(variant["summary"]).split())[:155].strip() or title
    if (head.canonical != [urls[language]] or head.alternates != {**urls, "x-default": urls["ko"]}
            or not head.title.startswith(title + " | Web-R") or head.meta.get("og:title") != head.title
            or head.meta.get("description") != description
            or variant.get("cover_alt") and head.meta.get("og:image:alt") != variant["cover_alt"].strip()
            or variant["description"].strip() not in page):
        raise Blocked("workshop_edition_testgo_seo")


def verify_workshop_editions_testgo(editions):
    if not editions:
        raise Blocked("workshop_edition_testgo_empty")
    deadline = monotonic() + 145
    headers, initial = checked_response("/workshop/ajax_list/?lang=ko", deadline)
    epoch = test_generation(headers)

    def check_language(language):
        if language == "ko":
            raw = initial
        else:
            headers, raw = checked_response("/workshop/ajax_list/?" + urlencode({"lang": language}), deadline)
            if test_generation(headers) != epoch:
                raise Blocked("workshop_edition_testgo_authority_changed")
        catalog = strict_json(raw)
        if not isinstance(catalog, dict) or catalog.get("ok") is not True or catalog.get("complete") is not True:
            raise Blocked("workshop_edition_testgo_catalog")
        items = catalog.get("workshops")
        if not isinstance(items, list) or any(not isinstance(item, dict) or not isinstance(item.get("uuid"), str) for item in items):
            raise Blocked("workshop_edition_testgo_catalog")
        rows = {item["uuid"]: item for item in items}
        if len(rows) != len(items):
            raise Blocked("workshop_edition_testgo_catalog_duplicate")
        for uid, edition in editions.items():
            check_display(rows.get(uid, {}), edition, edition["variants"][language])
            check_detail(uid, edition, language, epoch, deadline)

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(check_language, SUPPORTED_LANGUAGES))
    check_sitemap(epoch, deadline, editions)
    return {"generation": epoch[0], "workshop_editorial_generation": epoch[1],
            "workshop_edition_sha256": {uid: digest(canonical(edition)) for uid, edition in editions.items()}}
