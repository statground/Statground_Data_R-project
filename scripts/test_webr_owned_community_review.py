from datetime import date
from contextlib import redirect_stdout
from html import escape
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
import unittest
from unittest.mock import patch

from community_workshop_editions import EDITION_DIRECTORY, EDITION_SCHEMA
from owned_publication import Blocked, Jobs, REQUEST_SCHEMA, canonical, digest
from owned_publication_workers import Worker, git
from qualify_webr_community_locales import receipt_artifact
from r_ecosystem_locales import SUPPORTED_LANGUAGES
from webr_owned_community_review import discover, record_testgo, remote_revisions, review_ids
from workshop_edition_readback import SITEMAP_ORIGIN, TESTGO, workshop_urls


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
        paths += [f"{EDITION_DIRECTORY}/rconf-user-2004/edition.json", f"{EDITION_DIRECTORY}/another-event/preview.json"]
        paths.append("r-community/tools/inventory.py")
        with patch("webr_owned_community_review.git", return_value="\0".join(paths).encode()):
            self.assertEqual(review_ids("repo", "base", "head"),
                             ([uid, "rconf-user-2004"], ["rconf-user-2004"], ["rconf-user-2004"]))

    def test_locale_only_revision_is_reviewed_under_the_original_article_id(self):
        uid = "b494a6e0-2428-241f-060a-d1bb814646d3"
        path = f"r-community/posts/{uid}/locales.json\0".encode()
        with patch("webr_owned_community_review.git", return_value=path):
            self.assertEqual(review_ids("repo", "base", "head"), ([uid], [], []))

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

    def test_workshop_selected_bytes_are_signed_once_and_reused_only_at_the_same_generation(self):
        with TemporaryDirectory() as root:
            root = Path(root)
            repo, state = root / "source", root / "jobs"
            repo.mkdir()
            git(repo, "init", "-q")
            git(repo, "remote", "add", "origin", "https://github.com/statground/web-r_contents.git")

            def commit(relative, body):
                source = repo / relative
                source.parent.mkdir(parents=True, exist_ok=True)
                source.write_bytes(canonical(body))
                git(repo, "add", "--", relative)
                git(repo, "-c", "user.name=Owner Fixture", "-c", "user.email=fixture@example.test", "commit", "-qm", relative)
                return git(repo, "rev-parse", "HEAD").decode().strip()

            uid = "rconf-user-2004"
            variants = {lang: {"title": f"Title {lang}", "summary": f"Summary {lang}",
                               "description": f"<p>Body {lang}</p>", "cover_alt": f"Cover {lang}"}
                        for lang in SUPPORTED_LANGUAGES}
            edition = {"uuid": uid, "slug": uid, "source_sha256": "a" * 64, "variants": variants}
            head = commit(f"{EDITION_DIRECTORY}/{uid}/edition.json", {"schema": EDITION_SCHEMA, **edition})
            key = b"\x11" * 32
            request = {"schema": REQUEST_SCHEMA, "app": "webr", "job_type": "community.review",
                       "target_environment": "testgo", "run_key": "2026-12-20T18:30:00+09:00",
                       "repository": "statground/web-r_contents", "commit_sha": head, "content_ids": [uid],
                       "idempotency_key": "community-review:workshop-fixture"}
            jobs = Jobs(state)
            approval = {**request, "repository_path": str(repo), "tools_commit": head, "review_workshop_edition_ids": [uid]}
            queued, _ = jobs.submit(request)
            reviewed = Worker(jobs, {"webr": key}, [approval]).run(queued["job_id"])
            self.assertEqual(reviewed["state"], "validated", reviewed["reason"])
            _, review_zip = receipt_artifact(state, key, queued["job_id"], {"validated"})
            source = "r-community/queue/2026-12-20-test-publication-selection.json"
            selected = {"owner_review": {"job_id": queued["job_id"], "artifact_sha256": review_zip.zip_sha256, "commit_sha": head},
                        "review_commit": head, "review_artifact_id": "owner:" + queued["job_id"], "community_uuids": [],
                        "existing_workshop_cover_ids": [], "existing_workshop_edition_ids": [uid],
                        "excluded_unverified_community_uuids": [],
                        "scope": "TEST only; validated content selection for the owner publisher, not a native deployment trigger or acknowledgment"}
            selection_head = commit(source, selected)
            parent, overlay = "b" * 64, "c" * 64

            def response(path, _deadline, fields=None):
                url = urlsplit(path)
                language = parse_qs(url.query).get("lang", ["ko"])[0]
                headers = {"X-Webr-Publication-Authority-Community": parent, "X-Webr-Test-Editorial-Generation": overlay,
                           "X-Webr-Publication-Phase-Community": "steady", "Content-Language": language}
                variant = variants[language]
                row = {"uuid": uid, "slug": uid, "active": True, **variant, "cover_image_alt": variant["cover_alt"]}
                if url.path == "/workshop/ajax_list/":
                    return headers, canonical({"ok": True, "complete": True, "workshops": [row]})
                if url.path == "/workshop/ajax_read/":
                    self.assertEqual(fields, {"uuid": uid})
                    return headers, canonical({"ok": True, "workshop": row})
                if url.path == "/sitemap_workshop_index.xml":
                    return headers, (f'<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                                     f'<sitemap><loc>{SITEMAP_ORIGIN}/sitemap_workshop.xml</loc></sitemap></sitemapindex>').encode()
                if url.path == "/sitemap_workshop.xml":
                    urls = workshop_urls(SITEMAP_ORIGIN, uid)
                    alternates = "".join(f'<xhtml:link rel="alternate" hreflang="{code}" href="{address}" />'
                                         for code, address in {**urls, "x-default": urls["ko"]}.items())
                    entries = "".join(f"<url><loc>{address}</loc>{alternates}</url>" for address in urls.values())
                    return headers, (f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" '
                                     f'xmlns:xhtml="http://www.w3.org/1999/xhtml">{entries}</urlset>').encode()
                urls = workshop_urls(TESTGO, uid)
                self.assertEqual(TESTGO + path, urls[language])
                title = escape(variant["title"]) + " | Web-R Workshop"
                alternates = "".join(f'<link rel="alternate" hreflang="{code}" href="{address}">'
                                     for code, address in {**urls, "x-default": urls["ko"]}.items())
                return headers, (f'<title>{title}</title><meta property="og:title" content="{title}">'
                                 f'<meta name="description" content="{variant["summary"]}">'
                                 f'<meta property="og:image:alt" content="{variant["cover_alt"]}">'
                                 f'<link rel="canonical" href="{urls[language]}">{alternates}{variant["description"]}').encode()

            args = (repo, selection_head, head, source, selected, state, key, root / "archive")
            with patch("workshop_edition_readback.checked_response", side_effect=response) as probe, redirect_stdout(StringIO()):
                self.assertEqual(record_testgo(*args), 0)
                self.assertEqual(probe.call_count, 23 * 3 + 2)
                test_request = {**request, "commit_sha": selection_head, "idempotency_key": "community:testgo:" + selection_head}
                test_job, created = jobs.submit(test_request)
                self.assertFalse(created)
                test_receipt, test_zip = receipt_artifact(state, key, test_job["job_id"], {"test_verified"})
                self.assertEqual(test_zip.files()["community-workshop-editions.json"], review_zip.files()["community-workshop-editions.json"])
                self.assertEqual(test_receipt["evidence"]["test_readback"]["workshop_edition_sha256"], {uid: digest(canonical(edition))})
                probe.reset_mock()
                self.assertEqual(record_testgo(*args), 0)
                probe.assert_called_once()
                overlay = "d" * 64
                with self.assertRaisesRegex(Blocked, "authority_changed"):
                    record_testgo(*args)
