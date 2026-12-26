"""Bounded consumer verification. The production observer has no caller-selected host or redirects."""

import json
import xml.etree.ElementTree as ET
from html import unescape
from html.parser import HTMLParser
from http.client import HTTPSConnection
from urllib.parse import quote

from editorial_evidence import LANGUAGES, Invalid, require
from owned_publication import canonical, digest, timestamp

ORIGIN = "https://www.statground.net"


def fetch(path):
    conn = HTTPSConnection("www.statground.net", timeout=6)
    try:
        conn.request(
            "GET",
            path,
            headers={"Cache-Control": "no-cache", "Accept-Encoding": "identity"},
        )
        response = conn.getresponse()
        if response.status >= 500 or response.status == 429:
            raise OSError("readback unavailable")
        body = response.read((4 << 20) + 1)
        require(len(body) <= 4 << 20, "oversize")
        return response.status, dict(response.getheaders()), body.decode()
    finally:
        conn.close()


class Render(HTMLParser):
    def __init__(self, body):
        super().__init__()
        self.nodes = {}
        self.text = {}
        self.active = None
        self.feed(body)
        self.close()

    def handle_starttag(self, tag, attrs):
        fields = dict(attrs)
        self.nodes.setdefault(tag, []).append(fields)
        if (
            tag in ("title", "h1")
            or "data-editorial-body" in fields
            or fields.get("type") == "application/ld+json"
        ):
            self.active = tag
            self.text[tag] = ""

    def handle_data(self, data):
        if self.active:
            self.text[self.active] += data

    def handle_endtag(self, tag):
        if self.active == tag:
            self.active = None

    def one(self, tag):
        nodes = self.nodes.get(tag, [])
        require(len(nodes) == 1, "missing_or_duplicate_element")
        return nodes[0]

    def metadata(self, path, generation, lang, alternates, default):
        require(
            self.one("main").get("data-generation") == generation
            and self.one("html").get("lang") == lang,
            "generation_or_language",
        )
        links = self.nodes.get("link", [])
        require(
            [n.get("href") for n in links if n.get("rel") == "canonical"]
            == [ORIGIN + path],
            "canonical",
        )
        got = [(n.get("hreflang"), n.get("href")) for n in links if n.get("hreflang")]
        require(
            dict(got) == {**alternates, "x-default": alternates[default]}
            and len(got) == len(alternates) + 1,
            "hreflang",
        )
        meta = {
            n.get("name", n.get("property")): n.get("content")
            for n in self.nodes.get("meta", [])
        }
        require(
            "noindex" not in meta.get("robots", "")
            and meta.get("og:url") == ORIGIN + path
            and self.text.get("title")
            and self.text["title"] == meta.get("og:title")
            and meta.get("description")
            and meta.get("og:description") == meta["description"],
            "metadata",
        )
        try:
            ld = json.loads(self.text.get("script", ""))
        except ValueError:
            raise Invalid("jsonld") from None
        require(
            ld.get("url") == ORIGIN + path and ld.get("inLanguage") == lang, "jsonld"
        )
        return meta, ld


def observe(generation, model, before, cid, get):
    items = model["items"]
    languages = [l for l in LANGUAGES if any(l in a["copies"] for a in items.values())]
    urls = {l: ORIGIN + f"/{l}/editorial/" for l in languages}
    expected = set(urls.values())
    for key, article in items.items():
        expected.update(urls[l] + key + "/" for l in article["copies"])
    receipts = {}

    def page(path, status=200):
        code, headers, body = get(path)
        headers = {k.lower(): v for k, v in headers.items()}
        require(
            code == status and headers.get("x-editorial-generation") == generation,
            "http_generation",
        )
        require(
            "no-store" in headers.get("cache-control", "")
            and ("noindex" in headers.get("x-robots-tag", "")) == (status == 404),
            "cache_or_robots",
        )
        receipts[path.split("?")[0] + str(len(receipts))] = digest(body.encode())
        return body

    xml = page("/sitemap-editorial.xml")
    require("<!" not in xml, "unsafe_xml")
    try:
        tree = ET.fromstring(xml)
    except ET.ParseError:
        raise Invalid("sitemap") from None
    locs = [n.text for n in tree.findall(".//{*}loc")]
    require(len(locs) == len(expected) and set(locs) == expected, "sitemap")
    old = before.get(cid, {}).get("copies", {})
    article = items.get(cid)
    copies = article["copies"] if article else {}
    variants = {l: urls[l] + cid + "/" for l in copies}
    for lang in sorted(old.keys() | copies.keys()):
        base = f"/{lang}/editorial/"
        path = base + cid + "/"
        copy = copies.get(lang)
        detail = page(path, 200 if copy else 404)
        listing = page(base, 200 if lang in languages else 404)
        query = (copy or old[lang])["title"][:50]
        search = page(
            base + "?q=" + quote(query, safe=""), 200 if lang in languages else 404
        )
        if lang in languages:
            catalog = Render(listing)
            _, index = catalog.metadata(base, generation, lang, urls, languages[0])
            require(
                index.get("version") == generation
                and index.get("@type") == "CollectionPage",
                "list_generation",
            )
            for view in (catalog, Render(search)):
                links = {n.get("href") for n in view.nodes.get("a", [])}
                require((path in links) == bool(copy), "discovery")
            require("noindex" in search, "search_indexable")
        if not copy:
            continue
        view = Render(detail)
        meta, ld = view.metadata(path, generation, lang, variants, article["original"])
        node = view.one("article")
        require(
            node.get("data-content-id") == cid
            and node.get("data-revision") == article["revision"]
            and node.get("data-copy-revision") == copy["revision"]
            and node.get("data-source-revision") == article["source_revision"],
            "revision",
        )
        desc = " ".join(unescape(copy["summary"]).split())
        require(
            meta["description"]
            == (desc[:160].strip() + "..." if len(desc) > 160 else desc)
            and view.text.get("h1") == copy["title"]
            and view.text["title"].startswith(
                " ".join(unescape(copy["title"]).split()) + " · "
            )
            and ld.get("identifier") == cid
            and ld.get("version") == article["revision"]
            and ld.get("isPartOf", {}).get("version") == generation
            and ld.get("headline") == copy["title"]
            and ld.get("dateModified") == article["updated"]
            and ld.get("datePublished") == article["published"]
            and ld.get("citation")
            == [s["url"] or s["title"] for s in article["sources"]],
            "content_metadata",
        )
        result = article["result"]
        body = copy["body"]
        if result:
            value = (
                f"{result['value']} {result['unit']} {result['currency'] or ''}".strip()
            )
            body = body.replace("{{result}}", value)
            require(
                view.one("figure").get("data-proof") == result["proof"]
                and view.one("table") is not None
                and value in detail,
                "result",
            )
        require(view.text.get("p") == body, "body")
    return {
        "generation": generation,
        "environment": model["environment"],
        "observed_at": timestamp(),
        "consumer_sha256": digest(canonical(receipts)),
        "reads": len(receipts),
        "urls": len(expected),
    }


def observe_public(generation, model, before, cid):
    require(model["environment"] == "production", "wrong_environment")
    return observe(generation, model, before, cid, fetch)
