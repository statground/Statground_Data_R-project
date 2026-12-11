import hashlib
import io
import json
from datetime import date
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from backfill_r_community_jsonl_to_clickhouse import main, prepare_replay_bundle, verify_replay_bundle, verify_replay_write_pressure
from capture_webr_community import batch_checkpoint
from collect_r_sources import make_external_id, write_capture_file


def encode(value):
    return json.dumps(value, sort_keys=True).encode("utf-8")


class CommunityReplayBundleTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "replay.tar.gz"
        rss_id = "da840330-779e-4802-a4b7-95b0b7525778"
        reddit_id = "95cb3fc8-1a56-471c-8cee-9ad5a9666997"
        url = "https://example.org/original-rss"
        link = "https://example.org/posts/1"
        rss = f"""<rss version="2.0"><channel><item>
          <guid isPermaLink="false">a-1</guid><link>{link}</link><title>Principles of R</title>
          <pubDate>Mon, 23 Nov 2026 16:30:00 GMT</pubDate></item></channel></rss>""".encode()
        reddit_link = "/r/rstats/comments/abc1/topic/"
        reddit_url = "https://mirror.example/r/rstats/new/"
        html = f"""<div class="post" id="abc1">
          <div class="post_header"><span class="created" title="Nov 24 2026, 16:20:00 UTC"></span></div>
          <h2 class="post_title">R question</h2><a class="post_comments" href="{reddit_link}">Comments</a>
        </div>""".encode()
        rss_sha = hashlib.sha256(rss).hexdigest()
        reddit_sha = hashlib.sha256(html).hexdigest()
        rss_receipt = {
            "schema": "webr.rss_capture.v1", "status": 200, "source_id": "r-help",
            "url": url, "rss_capture_id": rss_id, "rss_payload_sha256": rss_sha,
            "object_path": f"l0/{rss_sha}.xml",
        }
        reddit_receipt = {
            "schema": "webr.reddit_listing_capture.v1", "status": 200, "source_id": "reddit:r/rstats",
            "url": reddit_url, "listing_capture_id": reddit_id, "listing_payload_sha256": reddit_sha,
            "object_path": f"l0/{reddit_sha}.html",
        }
        self.rows = [{
            "external_id": make_external_id("r-help", "a-1"), "source_id": "r-help",
            "title": "Principles of R", "canonical_url": link, "published_at": "2026-11-24T01:30:00+09:00",
            "raw": {"collector": "rss", "rss_capture_id": rss_id, "rss_payload_sha256": rss_sha,
                    "entry_id": "a-1", "link": link, "feed_url": url},
        }, {
            "external_id": make_external_id("reddit:r/rstats", "t3_abc1"), "source_id": "reddit:r/rstats",
            "title": "R question", "canonical_url": "https://www.reddit.com" + reddit_link,
            "published_at": "2026-11-25T01:20:00+09:00",
            "raw": {"collector": "reddit_public_html", "listing_capture_id": reddit_id,
                    "listing_payload_sha256": reddit_sha, "permalink": reddit_link, "name": "t3_abc1",
                    "listing_url": reddit_url},
        }]
        self.files = {
            f"inbound/{rss_id}.json": encode(rss_receipt),
            f"inbound/{reddit_id}.json": encode(reddit_receipt),
            rss_receipt["object_path"]: rss,
            reddit_receipt["object_path"]: html,
        }

    def write_archive(self, changed=None, symlink=False):
        files = {**self.files, "l1/latest.jsonl": b"".join(encode(row) + b"\n" for row in self.rows)}
        manifest = encode({
            "schema": "webr.community.replay.v1", "period_kst": ["2026-11-24", "2026-11-25"],
            "rows": len(self.rows),
            "files": {name: hashlib.sha256(body).hexdigest() for name, body in files.items()},
        })
        if changed:
            files[changed] += b"modified"
        with tarfile.open(self.path, "w:gz") as out:
            for name, body in {"manifest.json": manifest, **files}.items():
                item = tarfile.TarInfo(name)
                item.size = len(body)
                out.addfile(item, io.BytesIO(body))
            if symlink:
                member = tarfile.TarInfo("inbound/11111111-1111-1111-1111-111111111111.json")
                member.type = tarfile.SYMTYPE
                member.linkname = "/untrusted"
                out.addfile(member)
        return hashlib.sha256(manifest).hexdigest()

    def test_one_bundle_verifies_exact_sources_and_kst_dates(self):
        digest = self.write_archive()
        rows, proof = verify_replay_bundle(self.path, digest)
        self.assertEqual(rows, self.rows)
        self.assertEqual(proof["capture_count"], 2)
        self.assertEqual(proof["covered_dates"], 2)

    def test_prepare_replay_from_archive_deduplicates_rows_and_never_replaces_output(self):
        batch = self.path.parent / "captured"
        batch.mkdir(mode=0o700)
        for name in ("capture", "capture/inbound", "capture/l0", "normalized"):
            (batch / name).mkdir(mode=0o700)
        for name, body in self.files.items():
            write_capture_file(batch / "capture" / name, body)
        required = frozenset(row["source_id"] for row in self.rows)
        write_capture_file(batch / "capture_config.yaml", encode({"sources": [{"id": source} for source in sorted(required)]}))
        write_capture_file(batch / "normalized/latest.jsonl", b"".join(encode(row) + b"\n" for row in self.rows))
        write_capture_file(batch / "normalized/latest_report.json", encode({
            "item_count": 2, "started_at": "2026-11-26T10:00:00+09:00", "finished_at": "2026-11-26T10:01:00+09:00",
            "source_counts": dict.fromkeys(required, 1), "errors": [],
        }))
        checkpoint = batch_checkpoint(batch, required)
        write_capture_file(batch / "checkpoint.json", encode({**checkpoint, "source_code_commit": "a" * 40}))

        first_day, last_day = date(2026, 11, 24), date(2026, 11, 26)
        proof = prepare_replay_bundle(self.path, [batch, batch], first_day, last_day)
        original = self.path.read_bytes()
        rows, _ = verify_replay_bundle(self.path, proof["manifest_sha256"])
        self.assertEqual({row["external_id"] for row in rows}, {row["external_id"] for row in self.rows})
        self.assertEqual(proof["unobserved_dates"], 1)
        self.assertEqual(proof["archive_checkpoints"], 1)
        with self.assertRaises(FileExistsError):
            prepare_replay_bundle(self.path, [batch], first_day, last_day)
        self.assertEqual(self.path.read_bytes(), original)

    def test_rejects_altered_content_and_untrusted_archive_members(self):
        digest = self.write_archive(changed=next(iter(self.files)))
        with self.assertRaisesRegex(ValueError, "member hash"):
            verify_replay_bundle(self.path, digest)
        digest = self.write_archive(symlink=True)
        with self.assertRaisesRegex(ValueError, "unexpected or repeated replay member"):
            verify_replay_bundle(self.path, digest)

    def test_rejects_resealed_invented_reddit_date(self):
        self.rows[1]["published_at"] = "2026-11-24T01:20:00+09:00"
        digest = self.write_archive()
        with self.assertRaisesRegex(ValueError, "differs from source"):
            verify_replay_bundle(self.path, digest)

    def test_writer_refuses_pressure_gate_for_a_different_endpoint(self):
        with patch("clickhouse_pressure_gate.fetch_snapshot") as fetch, self.assertRaisesRegex(SystemExit, "same endpoint"):
            verify_replay_write_pressure({"CH_HOST": "known.example", "CH_URL": "https://different.example"})
        fetch.assert_not_called()

    def test_apply_requires_readback_of_the_archived_events(self):
        digest = self.write_archive()
        args = ["backfill", "--replay-bundle", str(self.path), "--manifest-sha256", digest, "--apply-replay"]
        stored_ids = {row["external_id"] for row in self.rows}
        with patch.object(sys, "argv", args), patch(
            "backfill_r_community_jsonl_to_clickhouse.load_env", return_value={}
        ), patch(
            "backfill_r_community_jsonl_to_clickhouse.verify_replay_write_pressure"
        ) as pressure, patch(
            "backfill_r_community_jsonl_to_clickhouse.load_existing_keys",
            side_effect=[(set(), set()), (stored_ids, set())],
        ), patch("backfill_r_community_jsonl_to_clickhouse.insert_rows") as insert:
            with self.assertRaisesRegex(SystemExit, "readback is incomplete"):
                main()
        pressure.assert_called_once()
        insert.assert_called_once()
