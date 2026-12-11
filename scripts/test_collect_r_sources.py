from contextlib import ExitStack
import datetime as dt
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import requests

from collect_r_sources import RSourceCollector, RedditRequestError
from validate_r_community_collection import main as validate_collection


def reddit_source(name):
    return {"type": "reddit_subreddit", "id": f"reddit:r/{name}", "subreddit": f"r/{name}"}


def response(status=200, payload=None):
    result = Mock(spec=requests.Response, status_code=status)
    result.json.return_value = payload
    return result


def listing(subreddit, post_id):
    return {
        "kind": "Listing",
        "data": {"children": [{"data": {
            "subreddit": subreddit,
            "id": post_id,
            "name": f"t3_{post_id}",
            "title": f"New post from r/{subreddit}",
            "permalink": f"/r/{subreddit}/comments/{post_id}/post/",
            "created_utc": int(dt.datetime.now(dt.timezone.utc).timestamp()) - 60,
        }}]},
    }


class RedditCollectionTest(unittest.TestCase):
    token = {"access_token": "fixture-token", "token_type": "bearer", "expires_in": 1800}
    user_agent = "linux:test.collector:v1 (by /u/fixture_user)"

    def setUp(self):
        self.patches = ExitStack()
        self.addCleanup(self.patches.close)
        self.patches.enter_context(patch.dict(os.environ, {
            "R_COMMUNITY_REDDIT_CLIENT_ID": "fixture-app",
            "R_COMMUNITY_REDDIT_CLIENT_SECRET": "fixture-private-value",
            "R_COMMUNITY_REDDIT_USER_AGENT": self.user_agent,
            "R_COMMUNITY_REDDIT_REQUEST_DELAY": "0",
            "R_COMMUNITY_REDDIT_429_COOLDOWN": "0",
            "R_COMMUNITY_REDDIT_REQUIRED_RETRY_ATTEMPTS": "2",
        }, clear=True))

    def collector(self, *sources):
        collector = RSourceCollector({"sources": list(sources)}, since_days=7, request_delay=0)
        self.addCleanup(collector.session.close)
        self.addCleanup(collector.reddit_session.close)
        request = self.patches.enter_context(patch.object(collector.reddit_session, "request"))
        return collector, request

    def test_required_subreddits_share_token_and_keep_source_ids(self):
        collector, request = self.collector(reddit_source("rstats"), reddit_source("rprogramming"))
        request.side_effect = [
            response(payload=self.token),
            response(payload=listing("rstats", "entry1")),
            response(payload=listing("rprogramming", "entry2")),
        ]

        rows = collector.run()

        self.assertEqual([row.source_id for row in rows], ["reddit:r/rstats", "reddit:r/rprogramming"])
        self.assertEqual([row.raw["subreddit"] for row in rows], ["rstats", "rprogramming"])
        self.assertTrue(all(row.raw["collector"] == "reddit_oauth" for row in rows))
        self.assertEqual(set(collector.source_observed_latest_item_at), set(collector.counts))
        self.assertEqual(collector.errors, [])
        token, *listings = request.call_args_list
        self.assertEqual(token.args, ("POST", "https://www.reddit.com/api/v1/access_token"))
        self.assertEqual(token.kwargs["auth"], ("fixture-app", "fixture-private-value"))
        self.assertEqual(token.kwargs["data"], {"grant_type": "client_credentials"})
        self.assertNotIn("Authorization", token.kwargs["headers"])
        for call, subreddit in zip(listings, ("rstats", "rprogramming")):
            self.assertEqual(call.args, ("GET", f"https://oauth.reddit.com/r/{subreddit}/new"))
            self.assertEqual(call.kwargs["headers"]["Authorization"], "Bearer fixture-token")
            self.assertNotIn("auth", call.kwargs)
        self.assertTrue(all(call.kwargs["headers"]["User-Agent"] == self.user_agent for call in request.call_args_list))
        self.assertTrue(all(call.kwargs["allow_redirects"] is False for call in request.call_args_list))

        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            config = out / "config.json"
            config.write_text(json.dumps(collector.config), encoding="utf-8")
            for feed in ("community:stackoverflow:r", "community:posit:latest-r-filtered"):
                collector.add_item(collector.make_item(
                    source={"type": "rss"}, source_id=feed, source_url="https://example.org/",
                    canonical_url=f"https://example.org/{feed}", title="Fresh item",
                    published_at=rows[0].published_at,
                ))
            collector.write_outputs(out)
            with patch("sys.argv", ["validate", "--config", str(config),
                                    "--jsonl", str(out / "latest.jsonl"),
                                    "--report", str(out / "latest_report.json")]), \
                    patch("builtins.print"):
                self.assertEqual(validate_collection(), 0)

    def test_missing_credentials_report_source_failure_without_network(self):
        os.environ.pop("R_COMMUNITY_REDDIT_CLIENT_SECRET")
        collector, request = self.collector(reddit_source("rstats"))

        self.assertEqual(collector.run(), [])
        self.assertEqual(collector.errors[0]["source_id"], "reddit:r/rstats")
        self.assertIn("requires a registered client", collector.errors[0]["message"])
        request.assert_not_called()

    def test_invalid_credential_format_is_not_sent_or_exposed(self):
        invalid = "fixture-private-value\ninvalid"
        os.environ["R_COMMUNITY_REDDIT_CLIENT_SECRET"] = invalid
        collector, request = self.collector(reddit_source("rstats"))

        self.assertEqual(collector.run(), [])
        self.assertEqual(collector.errors[0]["message"], "Reddit OAuth client or User-Agent has an invalid format")
        request.assert_not_called()

    def test_oauth_denial_is_not_retried_or_exposed_and_other_sources_run(self):
        public_source = {"type": "rss", "id": "public-feed"}
        collector, request = self.collector(reddit_source("rstats"), reddit_source("rprogramming"), public_source)
        denied = response(403, {"error_description": "fixture-private-value"})
        request.return_value = denied

        with patch.object(collector, "collect_rss") as collect_rss:
            self.assertEqual(collector.run(), [])
        collect_rss.assert_called_once_with(public_source)
        request.assert_called_once()
        denied.json.assert_not_called()
        self.assertEqual(len(collector.errors), 2)
        self.assertTrue(all(error["message"] == "Reddit OAuth returned HTTP 403" for error in collector.errors))

    def test_required_listing_retries_transient_failure_with_same_token(self):
        collector, request = self.collector(reddit_source("rstats"))
        request.side_effect = [
            response(payload=self.token), response(429), response(payload=listing("rstats", "entry3")),
        ]

        self.assertEqual(len(collector.run()), 1)
        self.assertEqual(collector.errors, [])
        self.assertEqual([call.args[0] for call in request.call_args_list], ["POST", "GET", "GET"])

    def test_two_successes_refresh_expired_token_before_another_request(self):
        stats, programming = reddit_source("rstats"), reddit_source("rprogramming")
        collector, request = self.collector(stats, programming)
        request.side_effect = [
            response(payload=self.token), response(payload=listing("rstats", "entry4")),
            response(payload={**self.token, "access_token": "fixture-fresh-token"}),
            response(payload=listing("rprogramming", "entry5")),
        ]

        collector.collect_reddit_subreddit(stats)
        collector.reddit_token_expires_at = 0
        collector.collect_reddit_subreddit(programming)

        self.assertEqual(request.call_args.kwargs["headers"]["Authorization"], "Bearer fixture-fresh-token")
        self.assertEqual([call.args[0] for call in request.call_args_list], ["POST", "GET", "POST", "GET"])

    def test_listing_with_wrong_subreddit_is_rejected_before_any_row_is_recorded(self):
        source = reddit_source("rstats")
        collector, request = self.collector(source)
        mixed = listing("rstats", "entry6")
        mixed["data"]["children"].extend(listing("rprogramming", "entry7")["data"]["children"])
        request.side_effect = [response(payload=self.token), response(payload=mixed)]

        with self.assertRaisesRegex(RedditRequestError, "different or missing subreddit"):
            collector.collect_reddit_subreddit(source)
        self.assertEqual(collector.items, [])
        self.assertEqual(collector.source_observed_latest_item_at, {})

    def test_transport_errors_do_not_expose_credentials_or_tokens(self):
        source = reddit_source("rstats")
        collector, request = self.collector(source)
        request.side_effect = [
            response(payload=self.token),
            *[requests.ConnectionError("fixture-token")] * 3,
        ]

        self.assertEqual(collector.run(), [])
        self.assertEqual(request.call_count, 4)
        self.assertNotIn("fixture-token", json.dumps(collector.errors))
        self.assertEqual(collector.errors[0]["message"], "Reddit listing request failed")


if __name__ == "__main__":
    unittest.main()
