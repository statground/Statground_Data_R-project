import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import requests

from collect_r_sources import CollectorError, RSourceCollector, make_external_id, parse_reddit_public_listing


def post(post_id, group="rstats", timestamp="Nov 24 2026, 02:20:00 UTC", title="An R question"):
    return f"""<div class="post" id="{post_id}">
      <div class="post_header"><span class="created" title="{timestamp}">1 week ago</span></div>
      <h2 class="post_title"><a href="/r/{group}/comments/{post_id}/test/">{title}</a></h2>
      <a class="post_comments" href="/r/{group}/comments/{post_id}/test/">Comments</a>
    </div>"""


def response(url, html):
    result = requests.Response()
    result.status_code = 200
    result.url = url
    result.headers["Content-Type"] = "text/html"
    result._content = html.encode("utf-8")
    return result


class PublicRedditListingTest(unittest.TestCase):
    source_id = "reddit:r/rstats"
    url = "https://mirror.example/r/rstats/new/"

    def collector(self, root=None):
        source = {
            "type": "reddit_subreddit", "source_type": "community_forum", "id": self.source_id,
            "subreddit": "rstats", "public_listing_origin": "https://mirror.example", "public_listing_pages": 2,
        }
        return RSourceCollector({"sources": [source]}, since_days=None, request_delay=0, rss_capture_dir=root), source

    def test_matches_only_dated_visible_posts_from_the_requested_subreddit(self):
        html = post("abc1") + post("abc2", "rprogramming") + post("abc3", timestamp="1 week ago")
        html += post("abc4", title="[removed]") + post("abc5", timestamp="Nov 24 9999, 02:20:00 UTC")
        html += '<a href="https://another.example/new?sort=new&amp;after=t3_evil">next</a>'
        posts, cursor = parse_reddit_public_listing(html.encode(), "rstats")
        self.assertEqual([(record[0], record[2]) for record in posts], [("abc1", "An R question")])
        self.assertIsNone(cursor)

    def test_reuses_reddit_identity_preserves_source_time_and_captures_each_page(self):
        first = response(self.url, post("abc1") + '<a href="?sort=new&amp;after=t3_abc1">next</a>')
        second = response(self.url + "?sort=new&after=t3_abc1", post("abc1") + post("abc2"))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            collector, source = self.collector(root)
            with patch.object(collector, "fetch", side_effect=[first, second]) as fetch:
                collector.collect_reddit_subreddit(source)
            self.assertEqual([call.args[0] for call in fetch.call_args_list], [first.url, second.url])
            self.assertEqual(len(collector.items), 2)
            item = collector.items[0]
            self.assertEqual(item.external_id, make_external_id(self.source_id, "t3_abc1"))
            self.assertEqual(item.canonical_url, "https://www.reddit.com/r/rstats/comments/abc1/test/")
            self.assertEqual(item.published_at, "2026-11-24T11:20:00+09:00")
            self.assertEqual(collector.source_observed_latest_item_at[self.source_id].isoformat(), item.published_at)
            self.assertEqual(len(list((root / "inbound").glob("*.json"))), 2)
            capture_id = item.raw["listing_capture_id"]
            receipt = json.loads((root / "inbound" / f"{capture_id}.json").read_bytes())
            stored = (root / receipt["object_path"]).read_bytes()
            self.assertEqual(stored, first.content)
            self.assertEqual(hashlib.sha256(stored).hexdigest(), item.raw["listing_payload_sha256"])

    def test_challenge_or_off_source_redirect_cannot_satisfy_collection(self):
        for page in (response(self.url, "<title>Checking your browser</title>"), response("https://another.example/r/rstats/new/", post("abc1"))):
            collector, source = self.collector()
            with patch.object(collector, "fetch", return_value=page), self.assertRaises(CollectorError):
                collector.collect_reddit_subreddit(source)
            self.assertEqual(collector.items, [])
            self.assertEqual(collector.source_observed_latest_item_at, {})

    def test_alternate_replaces_an_incomplete_origin_without_moving_source_dates(self):
        collector, source = self.collector()
        source["public_listing_fallback_origin"] = "https://alternate.example"
        first = response(
            self.url,
            post("abc1", timestamp="Nov 25 2026, 02:20:00 UTC") + '<a href="?sort=new&amp;after=t3_abc1">next</a>',
        )
        alternate = response("https://alternate.example/r/rstats/new/", post("abc2"))
        with patch.object(collector, "fetch", side_effect=[first, requests.ConnectionError(), alternate]) as fetch:
            collector.collect_reddit_subreddit(source)

        self.assertEqual([call.args[0] for call in fetch.call_args_list], [first.url, first.url + "?sort=new&after=t3_abc1", alternate.url])
        self.assertEqual([item.external_id for item in collector.items], [make_external_id(self.source_id, "t3_abc2")])
        self.assertEqual(collector.items[0].raw["listing_url"], alternate.url)
        self.assertEqual(collector.source_observed_latest_item_at[self.source_id].isoformat(), "2026-11-24T11:20:00+09:00")
