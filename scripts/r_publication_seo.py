"""Read-only comparison of bounded, owner-captured Web-R pages. Never visits a URL."""

import json
from urllib.parse import urljoin, urlsplit
from urllib.robotparser import RobotFileParser
from xml.etree import ElementTree

from bs4 import BeautifulSoup

from r_publication_candidates import instant, require, sha

PRIMARY = "https://www.web-r.org"
HOSTS = {PRIMARY, "https://web-r.org", "https://testgo.web-r.org"}
TYPES = {
    "packages": {"SoftwareSourceCode", "SoftwareApplication"},
    "contents": {"Article", "BlogPosting"},
    "community": {"Article", "BlogPosting", "DiscussionForumPosting"},
}


def sitemap_rows(xml):
    require(len(xml) <= 2_000_000 and "<!" not in xml, "sitemap_input")
    root = ElementTree.fromstring(xml)
    require(root.tag.split("}")[-1] == "urlset", "sitemap_input")
    rows = {}
    for node in root.findall("{*}url"):
        url = node.findtext("{*}loc")
        require(url and url not in rows, "sitemap_duplicate")
        rows[url] = node.findtext("{*}lastmod")
    return rows


def one(soup, selector, attr=None):
    nodes = soup.select(selector)
    require(len(nodes) == 1, "seo_missing_or_duplicate")
    return nodes[0].get(attr) if attr else nodes[0].get_text(" ", strip=True)


def verify_html(html, area, item, language, canonical, links, test):
    require(len(html) <= 2_000_000, "html_size")
    soup = BeautifulSoup(html, "html.parser")
    page = item["editions"][language]
    title, description = page["title"], page["description"]
    require(
        one(soup, "html", "lang") == language
        and one(soup, "head title") == title
        and one(soup, "meta[name=description]", "content") == description,
        "seo_metadata",
    )
    require(one(soup, "link[rel=canonical]", "href") == canonical, "canonical")
    alternates = soup.select("link[rel=alternate][hreflang]")
    require(
        len(alternates) == len(links) and {x["hreflang"]: x["href"] for x in alternates} == links, "hreflang"
    )
    tags = [x.get("content", "").lower() for x in soup.select("meta[name=robots],meta[name=googlebot]")]
    require(any("noindex" in value or "none" in value for value in tags) == test, "robots")
    for name, value in (("url", canonical), ("title", title), ("description", description)):
        require(one(soup, f'meta[property="og:{name}"]', "content") == value, "open_graph")
    require("width=device-width" in (one(soup, "meta[name=viewport]", "content") or ""), "mobile_viewport")
    entities = []
    for node in soup.select('script[type="application/ld+json"]'):
        doc = json.loads(node.string)
        entities.extend(doc if isinstance(doc, list) else doc.get("@graph", [doc]))
    articles = [entity for entity in entities if entity.get("@type") in TYPES[area]]
    require(len(articles) == 1, "structured_type")
    entity = articles[0]
    require(
        entity.get("@context") == "https://schema.org"
        and entity["url"] == canonical
        and entity["inLanguage"] == language
        and entity.get("headline", entity.get("name")) == title
        and entity["description"] == description
        and instant(entity["datePublished"]) == instant(item["first_published"])
        and instant(entity["dateModified"]) == instant(item["updated_at"]),
        "structured_metadata",
    )
    for hidden in soup.select("script, style, template, [hidden], [aria-hidden=true]"):
        hidden.decompose()
    main = soup.select_one("main")
    require(main and page["body"] in main.get_text(" ", strip=True), "ssr_content")
    anchors = [urljoin(canonical, node["href"]) for node in main.select("a[href]")]
    require(all(url in anchors and url != canonical for url in item["originals"]), "source_links")
    require(any(url.startswith(PRIMARY + "/") and url != canonical for url in anchors), "internal_link")
    images = main.select("img")
    require(
        all(img.get("alt", "").strip() for img in images)
        and set(item["images"]) <= {img.get("src") for img in images},
        "image_alt",
    )


def verify_pages(area, item, generation_id, packet, budget_ms):
    """Packet includes a bounded, complete sitemap slice for this ID and detached reader bindings."""
    host = packet["origin"]
    require(host in HOSTS and packet["generation_id"] == generation_id, "public_generation_mismatch")
    test = host == "https://testgo.web-r.org"
    pages = packet["pages"]
    editions = item["editions"]
    urls = {lang: PRIMARY + row["path"] for lang, row in editions.items()}
    require(
        pages.keys() == editions.keys()
        and len(set(urls.values())) == len(urls)
        and len({row["title"] for row in editions.values()}) == len(editions),
        "locale_inventory",
    )
    links = {**urls, "x-default": urls["ko"]} if len(urls) > 1 else {}
    require(
        packet["sitemap_generation"] == generation_id
        and packet["sitemap_http"] == 200
        and packet["robots_http"] == 200,
        "seo_generation",
    )
    sitemap = sitemap_rows(packet["sitemap"])
    require(set(sitemap) == (set() if test else set(urls.values())), "sitemap_inventory")
    robots = RobotFileParser()
    robots.parse(packet["robots"].splitlines())
    for lang, page in pages.items():
        edition = editions[lang]
        url = host + edition["path"]
        require(
            page["url"] == url
            and page["http"] == 200
            and page["generation_id"] == generation_id
            and page["source_sha256"] == item["source_sha256"]
            and page["content_id"] == item["id"]
            and page["revision"] == item["revision"]
            and page["translation_revision"] == edition["revision"]
            and sha(page["html"].encode()) == page["html_sha256"],
            "public_generation_mismatch",
        )
        if not test:
            require(robots.can_fetch("*", url) and "noindex" not in page["x_robots_tag"].lower(), "robots")
            require(instant(sitemap[urls[lang]]) == instant(item["updated_at"]), "sitemap_lastmod")
        verify_html(page["html"], area, item, lang, urls[lang], links, test)
        require(set(page["browsers"]) == {"desktop", "mobile"}, "browser_coverage")
        for result in page["browsers"].values():
            require(
                result["keyboard"] is True
                and result["overflow"] is False
                and result["errors"] == 0
                and 0 < result["cold_ms"] <= budget_ms
                and 0 < result["warm_ms"] <= budget_ms,
                "browser_or_latency",
            )
            verify_html(result["dom"], area, item, lang, urls[lang], links, test)


def verify_withdrawal(response, url, private=False):
    require(
        urlsplit(url).hostname in {urlsplit(origin).hostname for origin in HOSTS}
        and response["url"] == url
        and response["http"] in ((401, 403, 404) if private else (404, 410))
        and response["body_absent"] is True
        and response["links_absent"] is True
        and url not in sitemap_rows(response["sitemap"]),
        "withdrawal_visible",
    )
