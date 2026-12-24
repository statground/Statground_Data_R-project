from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import build_webr_community_editorial_native as native
from owned_publication import Blocked, canonical, digest
from materialize_community_publication_runtime import write_owner_only


PARENT = "2026-12-15 00:00:00.000001"
PREFLIGHT = "2026-12-16 00:00:00.000001"
GENERATION = "2026-12-16 00:00:00.000002"
ID = "b494a6e0-2428-241f-060a-d1bb814646d3"


class CandidateTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.runtime = self.root / "request"
        self.runtime.mkdir(mode=0o700)
        self.request = {"identity": {"parent_authority": "a" * 64, "candidates": {"locales": "b" * 64}},
                        "parent_authority": "a" * 64, "parent_generation": PARENT,
                        "handoff": {"editorial_handoff_status": "selected"}, "cover_count": 0}
        projection = {
            "schema": "web-r.community.candidate-cdn-projection.v1", "generation": GENERATION,
            "item_count": 1, "identity_hash": "c" * 64, "source_sha256": "d" * 64, "items": {ID: "e" * 64},
        }
        projection_hash = digest(native.candidate_projection_json_bytes(projection))
        self.projection = {**projection, "projection_sha256": projection_hash}
        self.receipt = {"status": "candidate_loaded", "generation": GENERATION, "previous_generation": PARENT,
                        "visible_row_count": 1, "cdn_item_count": 1, "cdn_identity_hash": "c" * 64,
                        "source_sha256": "d" * 64, "cdn_projection_sha256": projection_hash}
        self.load_attempts = 0
        self.clocks = iter((PREFLIGHT, GENERATION))

    def loader(self, args, *, timeout):
        if "--query" in args:
            return next(self.clocks).encode()
        if "preflight" in args:
            return canonical({"status": "preflight_pass", "generation": PREFLIGHT, "previous_generation": PARENT})
        self.assertIn("load", args)
        self.load_attempts += 1
        path = Path(args[args.index("--cdn-projection-output") + 1])
        write_owner_only(path, canonical(self.projection))
        return canonical(self.receipt)

    @staticmethod
    def dump_candidate(_client, _config, _generation, path):
        write_owner_only(path, b"{}\n")
        return {"row_count": 1}

    def load(self):
        return native.load_candidate(self.runtime, self.request, Path("/loader"), Path("/client"),
                                     self.runtime / "inputs", {}, {ID})

    def test_native_candidate_load_is_reused_for_same_request(self):
        with (patch.object(native, "command", side_effect=self.loader),
              patch.object(native, "fetch_snapshot", return_value={}) as pressure,
              patch.object(native, "evaluate", return_value=[]),
              patch.object(native, "require_live_locale_parent"),
              patch.object(native, "dump_rows", side_effect=self.dump_candidate) as dump):
            self.assertEqual(self.load(), self.receipt)
            self.assertEqual(self.load(), self.receipt)
        self.assertEqual(self.load_attempts, 1)
        pressure.assert_called_once()
        dump.assert_called_once()
        self.assertEqual(native.read_settings(self.runtime / native.LOAD_INTENT)[0]["generation"], GENERATION)

    def test_ambiguous_candidate_load_keeps_the_generation_and_refuses_a_second_load(self):
        def interrupted(args, *, timeout):
            if "load" in args:
                self.load_attempts += 1
                raise Blocked("fixture_interrupted_load")
            return self.loader(args, timeout=timeout)

        with (patch.object(native, "command", side_effect=interrupted),
              patch.object(native, "fetch_snapshot", return_value={}),
              patch.object(native, "evaluate", return_value=[]),
              patch.object(native, "require_live_locale_parent")):
            with self.assertRaisesRegex(Blocked, "fixture_interrupted_load"):
                self.load()
            with self.assertRaisesRegex(Blocked, "generation_outcome_unknown"):
                self.load()
        self.assertEqual(self.load_attempts, 1)
        self.assertTrue((self.runtime / native.LOAD_INTENT).exists())
        self.assertFalse((self.runtime / native.LOAD_RECEIPT).exists())

    def test_pressure_gate_stops_before_recording_or_loading_a_generation(self):
        with (patch.object(native, "command", side_effect=self.loader),
              patch.object(native, "fetch_snapshot", return_value={}),
              patch.object(native, "evaluate", return_value=["fixture_pressure"])):
            with self.assertRaisesRegex(Blocked, "load_pressure_gate"):
                self.load()
        self.assertEqual(self.load_attempts, 0)
        self.assertFalse((self.runtime / native.LOAD_INTENT).exists())

    def test_local_export_commit_is_recovered_after_final_receipt_loss(self):
        repo = self.root / "cdn"
        repo.mkdir(mode=0o700)
        def git(*args):
            return native.git(repo, *args).decode().strip()

        git("init", "--quiet")
        git("remote", "add", "origin", "git@github.com:statground/web-r_CDN2_community.git")
        community = repo / "community/ko"
        community.mkdir(parents=True)
        (community / "index.json").write_text("{}\n")
        git("add", "community")
        git("-c", "user.name=Fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "Parent")
        parent = git("rev-parse", "HEAD")
        git("checkout", "--quiet", "--detach", parent)
        self.request["cdn_parent_commit"] = parent
        self.request["identity"]["candidates"]["covers"] = "e" * 64
        self.request["cover_count"] = 2

        proof = {"generation": GENERATION, "complete": True, "item_count": 1,
                 "identity_hash": "c" * 64, "content_hash": "f" * 64}
        report = {**self.request["handoff"], "generation": GENERATION, "export_deferred": False,
                  "generation_complete": True, "workshop_complete": True, "generation_item_count": 1,
                  "generation_identity_hash": "c" * 64, "generation_content_hash": "f" * 64,
                  "locale_parent_generation": PARENT,
                  "locale_parent_authority": "a" * 64, "locale_count": 23,
                  "workshop_cover_selected_count": 2, "workshop_cover_asset_count": 28}

        def export(args, *, timeout):
            self.assertIn("--editorial-handoff", args)
            (community / "generation-proof.json").write_bytes(canonical(proof))
            return canonical(report)

        with patch.object(native, "require_live_locale_parent"), patch.object(native, "command", side_effect=export) as run:
            first = native.local_cdn_candidate(self.runtime, repo, self.request, self.receipt, Path("/handoff"), Path("/env"))
            (self.runtime / native.CDN_RECEIPT).unlink()
            second = native.local_cdn_candidate(self.runtime, repo, self.request, self.receipt, Path("/handoff"), Path("/env"))
        run.assert_called_once()
        self.assertEqual(second, first)
        self.assertEqual(git("rev-list", "--count", "HEAD"), "2")
        self.assertEqual(first["cdn_proof_sha256"], digest(canonical(proof)))

    def test_resume_keeps_the_proved_load_and_refuses_changed_rows(self):
        request = {**self.request, "preserve_parent": True, "source_sha": "f" * 40}
        source = "a" * 40
        files = {
            native.LOAD_INTENT: canonical({"request": {**request, "source_sha": source}, "generation": GENERATION}),
            native.LOAD_RECEIPT: canonical({**self.receipt, "preserved_parent_authority": request["parent_authority"]}),
            native.PROJECTION: canonical(self.projection),
            native.ROWS: b"{}\n",
            "locale-parent.json": b"{}\n",
        }
        for file, body in files.items():
            write_owner_only(self.runtime / file, body)
        approved = {"runtime": self.runtime.name, "source": source, "generation": GENERATION,
                    "digests": {file: digest(body) for file, body in files.items()}}
        receipt = native.proved_load_for_export(self.runtime, request, {ID}, approved)
        self.assertEqual(receipt["generation"], GENERATION)
        self.assertEqual((self.runtime / native.LOAD_INTENT).read_bytes(), files[native.LOAD_INTENT])
        (self.runtime / native.ROWS).write_bytes(b"{\"changed\":true}\n")
        with self.assertRaisesRegex(Blocked, "recovered_load_evidence"):
            native.proved_load_for_export(self.runtime, request, {ID}, approved)


if __name__ == "__main__":
    unittest.main()
