from contextlib import redirect_stdout
import datetime as dt
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import requests

from collect_r_sources import RSourceCollector
from reddit_dropbox import RedditDropboxInbox, RedditInboxError, SCHEMA, decode_post
from validate_r_community_collection import main as validate_collection


def reddit_source(subreddit):
    return {"id": f"reddit:r/{subreddit}", "subreddit": subreddit, "type": "reddit_subreddit"}


def timestamp(days_ago):
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days_ago)).isoformat(timespec="seconds")


def event(subreddit, post_id, days_ago=1):
    return json.dumps({
        "schema": SCHEMA,
        "subreddit": subreddit,
        "url": f"https://www.reddit.com/r/{subreddit}/comments/{post_id}/some_title/",
        "title": f"New {subreddit} discussion",
        "content": "A post with multiline text\nquotes and ||| punctuation",
        "published_at": timestamp(days_ago),
    }).encode()


def response(payload=None, raw=b"", status=200):
    reply = requests.Response()
    reply.status_code = status
    reply._content = json.dumps(payload).encode() if payload is not None else raw
    reply.raw = Mock()
    reply.raw.read.return_value = raw
    return reply


def entry(subreddit, post_id, revision, modified_days_ago=0):
    name = f"{subreddit}-t3_{post_id}.txt"
    return {".tag": "file", "name": name, "rev": revision,
            "path_lower": f"/webr-reddit/{name}", "server_modified": timestamp(modified_days_ago)}


class RedditDropboxTest(unittest.TestCase):
    def setUp(self):
        config = patch.dict(os.environ, {
            "R_COMMUNITY_REDDIT_DROPBOX_PATH": "/webr-reddit",
            "R_COMMUNITY_REDDIT_DROPBOX_APP_KEY": "fixture-app",
            "R_COMMUNITY_REDDIT_DROPBOX_APP_SECRET": "fixture-secret",
            "R_COMMUNITY_REDDIT_DROPBOX_REFRESH_TOKEN": "fixture-refresh",
        }, clear=True)
        config.start()
        self.addCleanup(config.stop)

    def collector(self, *subreddits):
        collector = RSourceCollector({"sources": [reddit_source(subreddit) for subreddit in subreddits]}, 7, 0)
        self.addCleanup(collector.session.close)
        self.addCleanup(collector.reddit_inbox.session.close)
        return collector

    def test_imports_both_required_sources_into_existing_validator(self):
        collector = self.collector("rstats", "rprogramming")
        for source in ("community:stackoverflow:r", "community:posit:latest-r-filtered"):
            collector.add_item(collector.make_item(
                source={"type": "rss"}, source_id=source, source_url="https://example.org/",
                canonical_url=f"https://example.org/{source}", title="Fresh upstream post", published_at=timestamp(1),
            ))
        replies = [
            response({"access_token": "fixture-token"}),
            response({"entries": [entry("rstats", "older", "old1", 20)], "has_more": True, "cursor": "page-two"}),
            response({"entries": [entry("rstats", "abc123", "revstats"),
                                  entry("rprogramming", "def456", "revprogramming")], "has_more": False}),
            response(raw=event("rstats", "abc123")),
            response(raw=event("rprogramming", "def456")),
        ]
        with patch.object(collector.reddit_inbox.session, "post", side_effect=replies) as post, \
                patch.object(collector, "fetch", side_effect=AssertionError("legacy Reddit network path")):
            rows = collector.run()
        self.assertEqual(collector.errors, [])
        reddit = [row for row in rows if row.platform == "reddit"]
        self.assertEqual([row.source_id for row in reddit], ["reddit:r/rstats", "reddit:r/rprogramming"])
        self.assertEqual(reddit[0].raw["collector"], "reddit_ifttt_dropbox")
        self.assertIn("|||", reddit[0].summary)
        self.assertEqual(post.call_args_list[2].kwargs["json"], {"cursor": "page-two"})
        self.assertEqual(json.loads(post.call_args_list[3].kwargs["headers"]["Dropbox-API-Arg"]), {"path": "rev:revstats"})
        self.assertTrue(all(call.kwargs["allow_redirects"] is False for call in post.call_args_list))
        self.assertEqual(post.call_count, 5)
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            config = out / "config.json"
            config.write_text(json.dumps(collector.config), encoding="utf-8")
            collector.write_outputs(out)
            argv = ["validate", "--config", str(config), "--jsonl", str(out / "latest.jsonl"),
                    "--report", str(out / "latest_report.json")]
            with patch("sys.argv", argv), redirect_stdout(io.StringIO()):
                self.assertEqual(validate_collection(), 0)

    def test_recent_file_with_old_original_post_does_not_certify_a_source(self):
        collector = self.collector("rstats")
        replies = [
            response({"access_token": "fixture-token"}),
            response({"entries": [entry("rstats", "abc123", "abc")], "has_more": False}),
            response(raw=event("rstats", "abc123", days_ago=21)),
        ]
        with patch.object(collector.reddit_inbox.session, "post", side_effect=replies) as post, \
                patch.object(collector, "fetch", side_effect=AssertionError("legacy Reddit network path")):
            self.assertEqual(collector.run(), [])
        self.assertEqual(collector.source_observed_latest_item_at, {})
        self.assertEqual(collector.errors[0]["message"], "Reddit inbox contains no current matching posts")
        self.assertEqual(post.call_count, 3)

    def test_rejects_cross_subreddit_and_mismatched_post_id(self):
        now = dt.datetime.now(dt.timezone.utc)
        with self.assertRaisesRegex(RedditInboxError, "does not match"):
            decode_post(event("rstats", "abc123"), "rprogramming", "rprogramming-t3_abc123.txt", now)
        with self.assertRaisesRegex(RedditInboxError, "does not match"):
            decode_post(event("rstats", "abc123"), "rstats", "rstats-t3_other.txt", now)

    def test_rejects_listing_outside_the_selected_folder_before_downloading(self):
        box = RedditDropboxInbox("/webr-reddit")
        self.addCleanup(box.session.close)
        outside = {**entry("rstats", "abc123", "abc"), "path_lower": "/other-private-folder/t3_abc123.txt"}
        replies = [response({"access_token": "fixture-token"}), response({"entries": [outside], "has_more": False})]
        with patch.object(box.session, "post", side_effect=replies) as post:
            with self.assertRaisesRegex(RedditInboxError, "outside the selected inbox"):
                box.posts("rstats", 100, 7)
        self.assertEqual(post.call_count, 2)


if __name__ == "__main__":
    unittest.main()
