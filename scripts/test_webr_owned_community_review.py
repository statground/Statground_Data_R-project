from datetime import date, datetime, timedelta
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from owned_publication import Blocked, Jobs, REQUEST_SCHEMA, canonical, signed_receipt, verify_receipt
from webr_owned_community_review import discover, record_testgo, remote_revisions, review_ids, run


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

    def test_discovers_one_slot_for_same_commit_under_different_dates(self):
        head = "a" * 40
        refs = {"refs/heads/dot/r-community-2026-12-15": head,
                "refs/heads/dot/r-community-2026-12-16": head,
                "refs/pull/7/head": head}
        self.assertEqual(list(discover(refs, date(2026, 12, 16))), [(date(2026, 12, 15), head, [7])])

    def test_natural_review_reuses_signed_job_after_base_and_branch_date_change(self):
        today = datetime.now(ZoneInfo("Asia/Seoul")).date()
        first_slot = today - timedelta(days=1)
        head, main, tools = ("a" * 40, "b" * 40, "c" * 40)
        key = b"k" * 32
        uid = "b494a6e0-2428-241f-060a-d1bb814646d3"
        refs = {"refs/heads/main": main, f"refs/heads/dot/r-community-{today}": head,
                "refs/pull/7/head": head}
        with TemporaryDirectory() as directory:
            state = Path(directory)
            key_path = state / "receipt.key"
            key_path.write_bytes(key)
            key_path.chmod(0o600)
            jobs = Jobs(state)
            request = {"schema": REQUEST_SCHEMA, "app": "webr", "job_type": "community.review",
                       "target_environment": "testgo", "run_key": f"{first_slot}T18:30:00+09:00",
                       "repository": "statground/web-r_contents", "commit_sha": head, "content_ids": [uid],
                       "idempotency_key": f"community-review:{first_slot}:{head}"}
            original, _ = jobs.submit(request)
            running = jobs.advance(original, "running")
            receipt = signed_receipt(key, running, "validated", {"review_only": True})
            jobs.advance(running, "validated", receipt)
            options = SimpleNamespace(repo=state / "git", state=state, tools_commit=tools,
                                      receipt_key=key_path, testgo_readback=False)
            with (patch("webr_owned_community_review.remote_revisions", return_value=refs),
                  patch("webr_owned_community_review.exact_repo"),
                  patch("webr_owned_community_review.fetch") as fetch,
                  patch("webr_owned_community_review.review_ids") as ids,
                  patch("webr_owned_community_review.Worker") as worker,
                  redirect_stdout(StringIO()) as output):
                self.assertEqual(run(options), 0)
            self.assertEqual(json.loads(output.getvalue()), {
                "pull_requests": [7], "commit_sha": head, "created": False,
                "job_id": original["job_id"], "state": "validated", "reason": None,
            })
            fetch.assert_not_called()
            ids.assert_not_called()
            worker.assert_not_called()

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

    def test_scheduled_readback_uses_existing_signed_jobs_for_the_live_authority(self):
        base, tools = "a" * 40, "b" * 40
        key = b"k" * 32
        current, earlier = "1" * 64, "2" * 64
        with TemporaryDirectory() as directory:
            state = Path(directory)
            key_path = state / "receipt.key"
            key_path.write_bytes(key)
            key_path.chmod(0o600)
            jobs = Jobs(state)
            receipts = {}
            for item, generation, revision in [
                ("b494a6e0-2428-241f-060a-d1bb814646d3", current, "c" * 40),
                ("rconf-user-2004", current, "d" * 40),
                ("rconf-user-2027", earlier, "e" * 40),
            ]:
                request = {"schema": REQUEST_SCHEMA, "app": "webr", "job_type": "community.review",
                           "target_environment": "testgo", "run_key": "2026-12-15T18:30:00+09:00",
                           "repository": "statground/web-r_contents", "commit_sha": revision,
                           "content_ids": [item], "idempotency_key": "community:testgo:" + revision}
                job, _ = jobs.submit(request)
                running = jobs.advance(job, "running")
                validated = jobs.advance(running, "validated")
                proof = signed_receipt(key, validated, "test_verified",
                                       {"test_readback": {"generation": generation, "scope": "live-test"}})
                jobs.advance(validated, "test_verified", proof)
                receipts[job["job_id"]] = verify_receipt(key, proof)
            artifact = SimpleNamespace(manifest={"runtime": {"controller_commit": tools}})
            options = SimpleNamespace(repo=state / "git", state=state, tools_commit=tools,
                                      receipt_key=key_path, archive_root=state / "archive", testgo_readback=True)
            with (patch("webr_owned_community_review.remote_revisions", return_value={"refs/heads/main": base}),
                  patch("webr_owned_community_review.fetch"),
                  patch("webr_owned_community_review.exact_repo"),
                  patch("webr_owned_community_review.latest_testgo_selection", return_value=("legacy", b"{}")),
                  patch("webr_owned_community_review.current_testgo_authority", return_value=current),
                  patch("webr_owned_community_review.receipt_artifact",
                        side_effect=lambda _state, _key, job_id, _stages: (receipts[job_id], artifact)),
                  patch("webr_owned_community_review.verify_community", return_value={"generation": current}) as verify,
                  patch("webr_owned_community_review.check_testgo") as legacy,
                  patch("webr_owned_community_review.Jobs") as write,
                  redirect_stdout(StringIO()) as output):
                self.assertEqual(run(options), 0)
            self.assertEqual({json.loads(line)["source_commit"] for line in output.getvalue().splitlines()},
                             {"c" * 40, "d" * 40})
            self.assertEqual(verify.call_count, 2)
            write.assert_not_called()
            legacy.assert_not_called()

    def test_owner_selection_uses_one_stable_test_job_and_rechecks_readback(self):
        review, selection_commit, later_main, tools = (c * 40 for c in "abcd")
        slug, job_id, artifact_sha = "rconf-user-2004", "e" * 64, "f" * 64
        source_path = "r-community/queue/2026-12-16-test-publication-selection.json"
        selection = {"owner_review": {"job_id": job_id, "artifact_sha256": artifact_sha, "commit_sha": review},
                     "review_commit": review, "review_artifact_id": "owner:" + job_id,
                     "community_uuids": [], "existing_workshop_cover_ids": [slug]}
        reviewed = {"request": {"commit_sha": review, "content_ids": [slug], "run_key": "2026-12-15T18:30:00+09:00"}}
        original = SimpleNamespace(zip_sha256=artifact_sha)
        readback = {"generation": "1" * 64, "scope": "live-test"}
        tested = {"evidence": {"test_readback": readback}}
        artifact = SimpleNamespace(manifest={"runtime": {"controller_commit": tools}})
        with (patch("webr_owned_community_review.git") as git,
              patch("webr_owned_community_review.source_file", return_value=canonical(selection)),
              patch("webr_owned_community_review.receipt_artifact", side_effect=[(reviewed, original), (tested, artifact)]),
              patch("webr_owned_community_review.Jobs") as jobs_class,
              patch("webr_owned_community_review.Worker") as worker,
              patch("webr_owned_community_review.verify_community", return_value={"generation": "1" * 64}) as verify,
              redirect_stdout(StringIO()) as output):
            git.side_effect = [selection_commit.encode(), b"", b"", b""]
            jobs_class.return_value.submit.return_value = ({"state": "test_verified", "job_id": "2" * 64}, False)
            self.assertEqual(record_testgo("repo", later_main, tools, source_path, selection, "state", b"x", "archive"), 0)
            request = jobs_class.return_value.submit.call_args.args[0]
            self.assertEqual(request["target_environment"], "testgo")
            self.assertEqual(request["content_ids"], [slug])
            self.assertEqual(request["commit_sha"], selection_commit)
            self.assertEqual(request["idempotency_key"], "community:testgo:" + selection_commit)
            self.assertIn('"created": false', output.getvalue())
            verify.assert_called_once()
            worker.assert_not_called()

        with (patch("webr_owned_community_review.git", side_effect=[selection_commit.encode(), b"", b"", b"changed"]),
              patch("webr_owned_community_review.source_file", return_value=canonical(selection)),
              patch("webr_owned_community_review.receipt_artifact", return_value=(reviewed, original)),
              patch("webr_owned_community_review.Jobs") as jobs):
            with self.assertRaisesRegex(Blocked, "selection_changed"):
                record_testgo("repo", later_main, tools, source_path, selection, "state", b"x", "archive")
            jobs.assert_not_called()
