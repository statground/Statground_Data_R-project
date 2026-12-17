from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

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
        self.request["identity"]["candidates"]["covers"] = "d" * 64
        self.request["cover_count"] = 1

        proof = {"generation": GENERATION, "complete": True, "item_count": 1,
                 "identity_hash": "c" * 64, "content_hash": "f" * 64}
        report = {**self.request["handoff"], "generation": GENERATION, "export_deferred": False,
                  "generation_complete": True, "workshop_complete": True, "generation_item_count": 1,
                  "generation_identity_hash": "c" * 64, "generation_content_hash": "f" * 64,
                  "locale_parent_generation": PARENT,
                  "locale_parent_authority": "a" * 64, "locale_count": 23,
                  "workshop_cover_selected_count": 1, "workshop_cover_asset_count": 4}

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

    def test_cdn_upload_confirms_same_commit_after_a_lost_push_response(self):
        parent, commit = "1" * 40, "2" * 40
        request = {**self.request, "cdn_parent_commit": parent, "source_sha": "3" * 40}
        candidate = {"cdn_commit": commit, "generation": GENERATION}
        input_ = Mock()
        origin = "git@github.com:statground/web-r_CDN2_community.git"

        def git(_repo, *args):
            if args[0] == "remote":
                return (origin + "\n").encode()
            self.assertIn("push", args)
            self.assertIn("--no-follow-tags", args)
            self.assertEqual(args[-1], f"{commit}:refs/heads/main")
            self.assertFalse(any(arg.startswith("--force") for arg in args))
            raise Blocked("fixture_push_response_lost")

        with (patch.object(native, "check_cdn_checkout"), patch.object(native, "git", side_effect=git) as git_call,
              patch.object(native, "native_owner_input_bundles") as qualify,
              patch.object(native, "require_signed_testgo_authority") as testgo_authority,
              patch.object(native, "require_live_locale_parent") as verify_parent,
              patch.object(native, "cdn_main", side_effect=(parent, parent, commit, commit))):
            first = native.upload_candidate(self.runtime, self.root, request, candidate, {"locales": input_})
            duplicate = native.upload_candidate(self.runtime, self.root, request, candidate, {"locales": input_})
        self.assertEqual(first, duplicate)
        self.assertEqual(first["remote_sha"], commit)
        self.assertEqual(first["status"], "cdn_commit_confirmed")
        self.assertEqual(sum("push" in call.args for call in git_call.call_args_list), 1)
        qualify.assert_called_once()
        verify_parent.assert_called_once_with(request["parent_authority"])
        testgo_authority.assert_called_once_with({"locales": input_})
        input_.verify_testgo.assert_not_called()

    def test_cdn_upload_stops_if_remote_moves_during_verification(self):
        parent, commit = "1" * 40, "2" * 40
        request = {**self.request, "cdn_parent_commit": parent, "source_sha": "3" * 40}
        candidate = {"cdn_commit": commit, "generation": GENERATION}
        with (patch.object(native, "check_cdn_checkout"),
              patch.object(native, "git", return_value=b"git@github.com:statground/web-r_CDN2_community.git\n") as git,
              patch.object(native, "native_owner_input_bundles"), patch.object(native, "require_live_locale_parent"),
              patch.object(native, "require_signed_testgo_authority"),
              patch.object(native, "cdn_main", side_effect=(parent, "4" * 40)),
              patch.object(native, "remote_cdn_contains", return_value=False) as contains):
            with self.assertRaisesRegex(Blocked, "cdn_remote_parent_changed"):
                native.upload_candidate(self.runtime, self.root, request, candidate, {})
        contains.assert_called_once_with(self.root, "4" * 40, commit)
        self.assertFalse(any("push" in call.args for call in git.call_args_list))
        self.assertFalse((self.runtime / native.UPLOAD_RECEIPT).exists())

    def test_reuses_uploaded_candidate_when_remote_main_advances(self):
        repo, remote, checkout = (self.root / name for name in ("source", "remote", "checkout"))
        for path in (repo, remote, checkout):
            path.mkdir(mode=0o700)
        native.git(remote, "init", "--bare", "--quiet")
        native.git(repo, "init", "--quiet", "-b", "main")
        native.git(repo, "config", "user.name", "Fixture")
        native.git(repo, "config", "user.email", "fixture@invalid")
        native.git(repo, "remote", "add", "origin", str(remote))

        def new_commit(title):
            native.git(repo, "commit", "-qm", title, "--allow-empty")
            return native.git(repo, "rev-parse", "HEAD").decode().strip()

        parent = new_commit("Parent")
        commit = new_commit("Signed CDN candidate")
        descendant = new_commit("Later CDN commit")
        native.git(repo, "push", "--quiet", "origin", "main")
        native.git(checkout, "init", "--quiet")
        native.git(checkout, "remote", "add", "origin", str(remote))
        native.git(checkout, "fetch", "--quiet", "--no-tags", "origin", commit)
        native.git(checkout, "checkout", "--quiet", "--detach", commit)
        refs = native.git(checkout, "for-each-ref")
        request = {**self.request, "cdn_parent_commit": parent, "source_sha": "3" * 40}
        candidate = {"cdn_commit": commit, "generation": GENERATION}

        with (patch.object(native, "check_cdn_checkout"),
              patch.object(native, "native_owner_input_bundles") as prepare_for_push):
            first_receipt = native.upload_candidate(self.runtime, checkout, request, candidate, {})
            next_head = new_commit("Another later commit")
            native.git(repo, "push", "--quiet", "origin", "main")
            second_receipt = native.upload_candidate(self.runtime, checkout, request, candidate, {})

        prepare_for_push.assert_not_called()
        self.assertEqual(first_receipt, second_receipt)
        self.assertEqual(first_receipt["main_at_confirmation"], descendant)
        self.assertEqual(first_receipt["remote_sha"], commit)
        self.assertEqual(native.cdn_main(checkout), next_head)
        self.assertEqual(native.git(checkout, "rev-parse", "HEAD").decode().strip(), commit)
        native.git(repo, "checkout", "--quiet", "--detach", parent)
        unrelated = new_commit("Different candidate from same parent")
        native.git(repo, "push", "--quiet", "origin", "HEAD:refs/heads/other-candidate")
        self.assertFalse(native.remote_cdn_contains(checkout, unrelated, commit))
        self.assertEqual(native.git(checkout, "for-each-ref"), refs)

    def test_staging_uses_remote_git_parent_and_certified_serving_generation(self):
        handoff, export_env = self.root / "handoff.json", self.root / "export.env"
        serving, git_parent, commit, source = "1" * 40, "2" * 40, "3" * 40, "4" * 40
        authority_path = self.root / "authority.json"
        authority = {"complete": True, "generation": PARENT,
                     "cdn_base_url": f"https://cdn.jsdelivr.net/gh/{native.CDN_REPOSITORY}@{serving}"}
        for path, body in ((handoff, b"{}"), (export_env, b""), (authority_path, canonical(authority))):
            write_owner_only(path, body)
        repo = self.root / "cdn"
        repo.mkdir(mode=0o700)
        editorial = Mock(spec=native.SignedEditorialInput)
        editorial.selection = {"community_uuids": [ID], "existing_workshop_cover_ids": []}
        provenance = {"editorial_packet_candidate_sha256": {"locales": "b" * 64},
                      "editorial_transfer_receipt_sha256": "c" * 64}
        sha = digest(native.go_canonical_json_bytes(authority))
        candidate = {"cdn_commit": commit, "generation": GENERATION, "export_sha256": "e" * 64}
        stage = {"status": "preflight_pass", "generation": GENERATION, "source_sha": source,
                 "cdn_commit": commit, "cdn_proof_sha256": "d" * 64}

        def git(_repo, *args):
            if "--show-toplevel" in args:
                return str(repo).encode()
            if "--abbrev-ref" in args:
                return b"HEAD\n"
            self.assertEqual(args[0], "status")
            return b""

        with (patch.object(native, "qualified_source"), patch.object(native, "native_runtime_parent"),
              patch.object(native, "read_handoff", return_value=({"locales": editorial}, provenance)),
              patch.object(native, "exact_repo") as exact, patch.object(native, "git", side_effect=git),
              patch.object(native, "cdn_main", return_value=git_parent), patch.object(native, "check_cdn_checkout") as checkout,
              patch.object(native, "require_live_locale_parent"), patch.object(native, "sql_loader"),
              patch.object(native, "require_signed_testgo_authority") as testgo_authority,
              patch.object(native, "native_owner_input_bundles", return_value=(None, None, None, None)),
              patch.object(native, "materialize"), patch.object(native, "install_native_preflight_client"),
              patch.object(native, "load_candidate", return_value=self.receipt) as loader,
              patch.object(native, "local_cdn_candidate", return_value=candidate),
              patch.object(native, "upload_candidate", return_value={
                  **candidate, "remote_sha": commit, "status": "cdn_commit_confirmed"}) as upload,
              patch.object(native, "prepare_release", return_value=stage) as prepare):
            result = native.build_candidate(handoff, authority_path, repo, export_env, self.root / "client.tgz", source,
                                            runner_temp=self.runtime)
        exact.assert_called_once_with(repo, native.CDN_REPOSITORY, serving)
        checkout.assert_called_with(repo, git_parent)
        self.assertEqual(loader.call_args.args[1]["parent_authority"], sha)
        self.assertEqual(loader.call_args.args[1]["cdn_parent_commit"], git_parent)
        self.assertEqual(upload.call_args.args[2], loader.call_args.args[1])
        self.assertEqual(prepare.call_args.args[5], commit)
        self.assertEqual(prepare.call_args.kwargs["verified_export_sha"], candidate["export_sha256"])
        testgo_authority.assert_called_once_with({"locales": editorial})
        editorial.verify_testgo.assert_not_called()
        self.assertEqual(result["status"], "preflight_pass")


if __name__ == "__main__":
    unittest.main()
