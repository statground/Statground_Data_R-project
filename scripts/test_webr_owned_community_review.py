from datetime import date
import unittest
from unittest.mock import patch

from webr_owned_community_review import discover, remote_revisions, review_ids


class CommunityReviewTest(unittest.TestCase):
    def test_discovers_only_dated_dot_heads_present_as_pr_heads(self):
        head, future, missing = "a" * 40, "b" * 40, "c" * 40
        refs = {"refs/heads/dot/r-community-2026-12-15": head, "refs/pull/7/head": head,
                "refs/heads/dot/r-community-2026-12-16": future, "refs/pull/8/head": future,
                "refs/heads/dot/r-community-2026-12-14": missing,
                "refs/heads/dot/r-community-2026-02-30": head,
                "refs/heads/other/r-community-2026-12-15": missing}
        self.assertEqual(list(discover(refs, date(2026, 12, 15))), [(date(2026, 12, 15), head, [7])])

    @patch("webr_owned_community_review.exact_repo_origin")
    @patch("webr_owned_community_review.git")
    def test_discovers_documented_and_legacy_branches_once_in_date_order(self, git, _):
        main, current, older = "a" * 40, "b" * 40, "c" * 40
        refs = {"refs/heads/main": main,
                "refs/heads/dot/r-community-2026-12-15": current,
                "refs/heads/dot/r-community/2026-12-15": current,
                "refs/heads/dot/r-community-2026-12-14-first-review": older,
                "refs/pull/9/head": current, "refs/pull/8/head": current, "refs/pull/7/head": older}
        git.return_value = "".join(f"{rev}\t{ref}\n" for ref, rev in refs.items()).encode()
        self.assertEqual(list(discover(remote_revisions("repo"), date(2026, 12, 15))),
                         [(date(2026, 12, 15), current, [8, 9]), (date(2026, 12, 14), older, [7])])
        self.assertIn("refs/heads/dot/r-community/*", git.call_args.args)
        self.assertIn("refs/heads/dot/r-community-*", git.call_args.args)

    def test_review_ids_are_unique_and_come_from_existing_data_paths(self):
        uid = "b494a6e0-2428-241f-060a-d1bb814646d3"
        paths = [f"r-community/posts/{uid}/{name}" for name in ("entry.json", "body.md", "locales.json")]
        paths += [f"r-community/workshop-artwork/rconf-user-2004/{name}" for name in ("cover.json", "cover.webp")]
        paths.append("r-community/tools/inventory.py")
        with patch("webr_owned_community_review.git", return_value="\0".join(paths).encode()):
            self.assertEqual(review_ids("repo", "base", "head"), ([uid, "rconf-user-2004"], ["rconf-user-2004"]))

    def test_locale_only_revision_is_reviewed_under_the_original_article_id(self):
        uid = "b494a6e0-2428-241f-060a-d1bb814646d3"
        path = f"r-community/posts/{uid}/locales.json\0".encode()
        with patch("webr_owned_community_review.git", return_value=path):
            self.assertEqual(review_ids("repo", "base", "head"), ([uid], []))
