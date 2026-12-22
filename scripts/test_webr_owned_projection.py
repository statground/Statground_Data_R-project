import json
import os
from pathlib import Path
import re
import stat
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

import webr_owned_projection_protocol as protocol
import webr_owned_projection_server as server
import webr_owned_projection_client as client
from webr_owned_community_worker import CommunityWorker
from export_community_cdn import go_canonical_json_bytes
from owned_publication import Blocked, COMMUNITY_NATIVE_STAGE_JOB, signed_receipt
from webr_community_candidate_stage import scheduled_candidate_transfer


class ProjectionTest(unittest.TestCase):
    def setUp(self):
        self.signer = Ed25519PrivateKey.generate()
        self.public = self.signer.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
        slug = "2026-12-16-verified"
        self.article = {"job_id": "a" * 64, "slug": slug, "uuid": protocol.identity(slug), "commit": "b" * 40,
                        "artifact_sha256": "c" * 64, "manifest_sha256": "d" * 64,
                        "document_sha256": "e" * 64, "rendered_sha256": "f" * 64,
                        "published_at": "2026-12-16T09:30:00+09:00"}

    def test_community_and_notebook_use_separate_owner_launchers(self):
        with patch.object(client, "run", return_value=b"{}") as run:
            client.remote("community-status")
            client.remote("status", self.article["job_id"])
        self.assertEqual(run.call_args_list[0].args[0], (*client.COMMUNITY_REMOTE, "community-status"))
        self.assertEqual(run.call_args_list[1].args[0], (*client.REMOTE, "status", self.article["job_id"]))
        self.assertEqual(client.COMMUNITY_REMOTE[:-1], client.REMOTE[:-1])
        self.assertNotEqual(client.COMMUNITY_REMOTE[-1], client.REMOTE[-1])

    def test_community_and_notebook_use_separate_source_settings(self):
        self.assertEqual(CommunityWorker(server).source_settings, Path("/etc/webr-owned-community.json"))
        self.assertNotEqual(CommunityWorker(server).source_settings, server.SETTINGS)

    def test_regular_cdn_export_consumes_only_the_signed_stage_files(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            parent = {"generation": "2026-12-23 01:37:00.001001", "fence_token": 41}
            parent_path = root / "locale-parent.json"
            protocol.save(parent_path, protocol.canonical(parent))
            parent_sha = protocol.sha(go_canonical_json_bytes(parent))
            inputs = dict(zip(client.FILES, (b'{"loader":true}', b'{"projection":true}', b'{"public_rows":true}\n'), strict=True))
            for name, blob in inputs.items():
                protocol.save(root / name, blob)
            request = {"job_type": COMMUNITY_NATIVE_STAGE_JOB, "target_environment": "production",
                       "expected_parent_generation": parent_sha}
            job = {"job_id": protocol.sha(protocol.canonical(request)), "state": "validated", "request": request}
            key = b"k" * 32
            stage = {"publication_executed": False, "parent_sha256": parent_sha, "generation": "2026-12-23 02:07:00.001001",
                     "loader_receipt_sha256": protocol.sha(inputs[client.FILES[0]]),
                     "artifacts": {"projection_file_sha256": protocol.sha(inputs[client.FILES[1]]),
                                   "public_rows_sha256": protocol.sha(inputs[client.FILES[2]])}}
            job["receipt"] = signed_receipt(key, job, "validated", stage)
            transfer, files = scheduled_candidate_transfer(job, key, root)
            with patch.object(client, "export_generation", return_value={"cdn_commit": "3" * 40}) as export:
                args = (transfer, files, job["job_id"], root, root, root, root, parent_path)
                self.assertEqual(client.export_scheduled_candidate(*args), {"cdn_commit": "3" * 40})
                self.assertEqual(export.call_args.args[-1](), inputs)
                self.assertEqual(export.call_args.kwargs["stage_binding"]["stage_job_id"], job["job_id"])
                protocol.save(root / client.FILES[2], b'{"public_rows":false}\n')
                with self.assertRaisesRegex(Blocked, "stage_artifacts_changed"):
                    scheduled_candidate_transfer(job, key, root)
                files[client.FILES[2]] = b'{"public_rows":false}\n'
                with self.assertRaisesRegex(ValueError, "staged bytes differ"):
                    client.export_scheduled_candidate(*args)
                export.assert_called_once()

    def test_released_projection_does_not_block_the_next_approved_notebook(self):
        old = self.article
        slug = "2026-12-17-next"
        new = {**old, "slug": slug, "uuid": protocol.identity(slug), "job_id": "f" * 64}
        document = dict.fromkeys(protocol.NOTEBOOK_FIELDS)
        articles = {a["slug"]: dict(a, id=a["slug"], archive_sha256=a["artifact_sha256"], schema="owned")
                    for a in (old, new)}
        publisher = SimpleNamespace(SOURCE="owner/repo", SHA=re.compile(r"[a-f0-9]{40}"), MAX_BYTES=1000,
                                    OWNED_SCHEMA="owned", OWNED_REQUESTS="requests/",
                                    PUBLIC_ORIGINS=("https://www.web-r.org", "https://web-r.org"),
                                    load_bundle=lambda _raw, slug: (articles[slug], document, None),
                                    native_row=lambda request, *_args: {"uuid_share": request["uuid"]},
                                    public_search_contains=lambda *_args: False,
                                    notebook_reader_matches=lambda *_args: True,
                                    require_testgo=lambda _row: None)

        def publisher_git(_repo, action, *args):
            if action == "show":
                return json.dumps(articles[Path(args[0]).stem])
            return b"42"

        article = {**old, "rendered_sha256": protocol.sha(protocol.canonical(document))}
        released = {"state": "released", "job_id": old["job_id"],
                    "article_sha256": protocol.sha(protocol.canonical(article))}
        unknown = {"state": "unknown", "job_id": new["job_id"]}
        with TemporaryDirectory() as tmp:
            state = Path(tmp)
            for item in (old, new):
                (state / (item["slug"] + ".json")).write_bytes(protocol.canonical({
                    "status": "pending_public_visibility", "native_status": "already_registered",
                    "blob": "1" * 40, "id": item["slug"], "uuid": item["uuid"],
                }))
            publisher.git = publisher_git
            with (patch.object(client, "git", return_value="git@github.com:owner/repo.git"),
                  patch.object(client, "remote", side_effect=[released, unknown]),
                  patch.object(publisher, "public_search_contains", wraps=publisher.public_search_contains) as search,
                  patch.object(publisher, "require_testgo", wraps=publisher.require_testgo) as testgo):
                chosen, checkpoint = client.pending_notebook(state, state, publisher)
        self.assertEqual(chosen["job_id"], new["job_id"])
        self.assertEqual(checkpoint, unknown)
        search.assert_called_once_with(publisher.PUBLIC_ORIGINS[0], {"uuid_share": new["uuid"]},
                                      f"/webr/notebook/view/{new['uuid']}/", "ko")
        testgo.assert_called_once_with({"uuid_share": new["uuid"]})

    def test_signed_handoff_binds_the_original_notebook_and_exact_generation(self):
        candidate = {"generation": "2026-12-16 01:00:00.123456", "cdn_commit": "4" * 40,
                     "proof_sha256": "5" * 64, "loader_receipt_sha256": "6" * 64}
        signed = protocol.signed(self.signer, "publish", self.article, candidate)
        output = protocol.verify(signed, self.public)
        self.assertEqual(output["handoff"], candidate)
        forged = json.loads(signed)
        forged["handoff"]["generation"] = "2026-12-16 02:00:00.123456"
        with self.assertRaises(InvalidSignature):
            protocol.verify(protocol.canonical(forged), self.public)
        changed = {**self.article, "uuid": protocol.identity("2026-12-16-another")}
        with self.assertRaises(ValueError):
            protocol.verify(protocol.signed(self.signer, "load", changed), self.public)

    def test_public_projection_preserves_parent_workshop_editions(self):
        editions = {"source_sha256": "a" * 64, "variants": {"ko": {"title": "Workshop"}}}
        before = {"items": {"original": {"editions": editions}}}
        changed = {"source_sha256": "b" * 64, "variants": editions["variants"]}
        decrypt = SimpleNamespace(decrypt_workshop=lambda raw, _key, _path: json.loads(raw))
        with TemporaryDirectory() as temp:
            tree = Path(temp)
            index = tree / "community/ko/workshop/index.json"
            index.parent.mkdir(parents=True)
            with (patch.object(client, "load_module", return_value=decrypt),
                  patch.object(client, "run", return_value=protocol.canonical(before))):
                index.write_bytes(protocol.canonical(before))
                client.verify_workshop_editions_preserved(tree, "a" * 40, tree, b"fixture")
                for workshop in ({}, {"editions": changed}):
                    with self.subTest(workshop=workshop):
                        index.write_bytes(protocol.canonical({"items": {"original": workshop}}))
                        with self.assertRaisesRegex(client.Pending, "existing_workshop_editions_would_change"):
                            client.verify_workshop_editions_preserved(tree, "a" * 40, tree, b"fixture")

    def test_locale_projection_uses_its_separate_approval_and_exact_test_source(self):
        slug = self.article["slug"]
        approved_path = f"publication/owned-verified/notebook-locales/{slug}.json"
        source = dict(self.article, id=slug, schema="owned", operation="locale_backfill",
                      archive_sha256=self.article["artifact_sha256"])
        doc = dict.fromkeys(protocol.NOTEBOOK_FIELDS)
        row = {"uuid_share": self.article["uuid"]}
        status = {"state": "unknown", "job_id": self.article["job_id"]}
        publisher = SimpleNamespace(SOURCE="owner/repo", SHA=re.compile(r"[a-f0-9]{40}"),
                                    MAX_BYTES=1000, OWNED_SCHEMA="owned", TESTGO="https://testgo.web-r.org",
                                    PUBLIC_ORIGINS=("https://www.web-r.org", "https://web-r.org"),
                                    load_bundle=lambda *_: (source, doc, None), native_row=lambda *_: row,
                                    owned_request_path=lambda _: approved_path,
                                    notebook_sitemap_languages=lambda _: ("ko", "en"),
                                    public_sitemap_contains=lambda *_: False,
                                    public_search_contains=lambda *_: True,
                                    notebook_reader_matches=lambda *_: True)

        def publisher_git(_repo, action, *args):
            if action == "show":
                self.assertEqual(args, (f"refs/remotes/origin/main:{approved_path}",))
                return json.dumps(source)
            return b"42"

        publisher.git = publisher_git
        with TemporaryDirectory() as tmp:
            state = Path(tmp)
            (state / (slug + ".json")).write_bytes(protocol.canonical({
                "status": "pending_public_visibility", "native_status": "registered",
                "blob": "1" * 40, "id": slug, "uuid": row["uuid_share"],
            }))
            with (patch.object(client, "git", return_value="git@github.com:owner/repo.git"),
                  patch.object(client, "remote", return_value=status),
                  patch.object(publisher, "public_sitemap_contains", wraps=publisher.public_sitemap_contains) as sitemap,
                  patch.object(publisher, "notebook_reader_matches", return_value=True) as read):
                chosen, checkpoint = client.pending_notebook(state, state, publisher)
                self.assertEqual(chosen["uuid"], row["uuid_share"])
                self.assertEqual(checkpoint, status)
                read.assert_called_once_with(publisher.TESTGO, row)
                sitemap.assert_called_once_with(publisher.PUBLIC_ORIGINS[0],
                                                f"/webr/notebook/view/{row['uuid_share']}/", ("ko", "en"))
                sitemap.return_value = True
                self.assertIsNone(client.pending_notebook(state, state, publisher))
                sitemap.return_value = False
                read.return_value = False
                with self.assertRaisesRegex(ValueError, "TEST Notebook locale source changed"):
                    client.pending_notebook(state, state, publisher)

    def test_same_job_never_reloads_or_republishes_the_native_generation(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for ancestor in ("jobs", "outbox", "state"):
                (root / ancestor).mkdir()
            state = {}
            def note(article, phase, **evidence):
                state.clear()
                state.update(state=phase, article_sha256=protocol.sha(protocol.canonical(article)), **evidence)
            def loaded_article(article, receipt):
                note(article, "candidate_loaded", generation=receipt["generation"],
                     loader_receipt_sha256="6" * 64, parent_authority={"generation": "parent"})
            def native_publication(article, handoff, parent):
                self.assertEqual(parent, {"generation": "parent"})
                note(article, "released", generation=handoff["generation"])
                raise OSError("interrupted ephemeral-file cleanup")
            native = SimpleNamespace(pressure=lambda: None, materialize=lambda: None,
                                     load=lambda article: {"generation": "2026-12-16 01:00:00.123456"},
                                     export=loaded_article, publish=native_publication)
            settings = root / "settings.json"
            settings.write_text("{}")
            with (patch.object(server, "ROOT", root), patch.object(server, "SETTINGS", settings),
                  patch.object(server, "read_bounded", side_effect=lambda path, *args: path.read_bytes()),
                  patch.object(server, "save"), patch.object(server, "check_readers"),
                  patch.object(server.os, "chown"), patch.object(server, "note", side_effect=note),
                  patch.object(server, "command", return_value=b"Runner.Listener\n"),
                  patch.object(server, "read_status", side_effect=lambda job_id: dict(state)),
                  patch.object(native, "load", wraps=native.load) as loaded,
                  patch.object(native, "publish", wraps=native.publish) as published,
                  patch.object(server, "Native", return_value=native)):
                load = {"operation": "load", "article": self.article}
                server.run_request(load)
                server.run_request(load)
                self.assertEqual(loaded.call_count, 1)
                release = {"operation": "publish", "article": self.article,
                           "handoff": {"generation": state["generation"]}}
                server.run_request(release)
                server.run_request(release)
                self.assertEqual(published.call_count, 1)
                self.assertEqual(state["state"], "released")

    def test_native_publish_failure_reports_only_allowed_stage_and_keeps_job_held(self):
        generation = "2026-12-16 01:00:00.123456"
        previous = {"state": "candidate_loaded", "generation": generation,
                    "parent_authority": {"generation": "parent"},
                    "article_sha256": protocol.sha(protocol.canonical(self.article))}
        stage = {"schema": "webr.community.publish-stage.v1", "stage": "candidate_stage",
                 "returned": False, "endpoint": "private endpoint details"}
        blocked = {"status": "blocked",
                   "error": server.PRELEASE_FAILURE_PREFIX + "receipt_validation (reader 1)"}
        unrelated = {"status": "blocked", "error": "private child diagnostic details"}
        stderr = b"\n".join(protocol.canonical(item) for item in (stage, blocked, unrelated))

        def note(article, state, **evidence):
            previous.update(state=state, **evidence)

        def native_publish(article, _handoff, _parent):
            note(article, "publishing", generation=generation)
            server.command(["publisher"], "native_publish", 5)

        def command_result(args, **_kwargs):
            if args[0] == "/usr/bin/ps":
                return SimpleNamespace(returncode=0, stdout=b"Runner.Listener\n")
            self.assertEqual(args, ["publisher"])
            return SimpleNamespace(returncode=2, stderr=stderr)

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "jobs" / self.article["job_id"]).mkdir(parents=True)
            native = SimpleNamespace(pressure=lambda: None, materialize=lambda: None, publish=native_publish)
            with (patch.object(server, "ROOT", root),
                  patch.object(server, "read_status", side_effect=lambda _job: dict(previous)),
                  patch.object(server, "read_bounded", return_value=b"{}"),
                  patch.object(server, "save"), patch.object(server, "check_readers"), patch.object(server, "note", side_effect=note),
                  patch.object(server, "Native", return_value=native),
                  patch.object(server.subprocess, "run", side_effect=command_result) as child):
                request = {"operation": "publish", "article": self.article, "handoff": {}}
                server.run_request(request)
                server.run_request(request)
        self.assertEqual(child.call_count, 2)  # One runner census and one publish attempt.
        self.assertEqual(previous["state"], "reconcile_required")
        self.assertEqual(previous["stage"], "native_publish")
        self.assertEqual(previous["native_diagnostic"], {
            "last_stage": "candidate_stage", "last_failed_stage": "candidate_stage",
            "reason": "receipt_validation", "reader_ordinal": 1,
        })

    def test_successful_native_publication_reports_only_allowlisted_stage_timings(self):
        timing = {"schema": "webr.community.publish-stage.v1", "stage": "commit", "returned": True,
                  "elapsed_ms": 1900, "detail": "private diagnostic"}
        sync = {**timing, "stage": "release_ack_sync", "elapsed_ms": 375}
        second = {**timing, "stage": "finalize", "elapsed_ms": 2300}
        invalid = [{**timing, "stage": "private stage"}, {**timing, "elapsed_ms": True},
                   {**timing, "elapsed_ms": -1}]
        stderr = b"\n".join(protocol.canonical(item) for item in (timing, *invalid, sync, second))
        child = SimpleNamespace(returncode=0, stdout=b'{"status":"released"}', stderr=stderr)
        with patch.object(server.subprocess, "run", return_value=child), patch("builtins.print") as log:
            self.assertEqual(server.command(["publisher"], "native_publish", 5), child.stdout)
        log.assert_called_once()
        self.assertEqual(json.loads(log.call_args.args[0]), {
            "event": "community_publication_stage_timings",
            "stages": [
                {"stage": "commit", "elapsed_ms": 1900, "returned": True},
                {"stage": "release_ack_sync", "elapsed_ms": 375, "returned": True},
                {"stage": "finalize", "elapsed_ms": 2300, "returned": True},
            ],
        })

    def test_native_inputs_are_source_qualified_before_using_a_staged_runtime(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            owner = root / "owner"
            owner.mkdir()
            manifest = owner / "manifest.json"
            manifest.write_bytes(b"initial-owner-manifest")
            native = object.__new__(server.Native)
            native.source = root
            native.workspace = root
            native.runtime = root / "runtime"
            native.head = "1" * 40
            native.sql_head = "2" * 40
            with (patch.object(server, "OWNER_INPUTS", owner),
                  patch.object(server, "read_bounded", side_effect=lambda path, *args: path.read_bytes()),
                  patch.object(native, "execute") as execute):
                native.materialize()
                native.runtime.mkdir()
                native.materialize()
                self.assertIn("--native-owner", execute.call_args_list[0].args[1])
                self.assertIn("--validate-inputs", execute.call_args_list[1].args[1])
                manifest.write_bytes(b"new-owner-manifest")
                with self.assertRaisesRegex(server.Hold, "notebook_owner_inputs_changed"):
                    native.materialize()
                self.assertEqual(execute.call_count, 2)

    def test_publish_holds_when_the_loaded_candidate_parent_has_changed(self):
        generation = "2026-12-16 01:00:00.123456"
        receipt = protocol.canonical({"generation": generation, "previous_generation": "parent"})
        handoff = {"generation": generation, "loader_receipt_sha256": protocol.sha(receipt)}
        native = object.__new__(server.Native)
        native.workspace = Path("/unused")
        with (patch.object(server, "read_bounded", return_value=receipt),
              patch.object(native, "current_parent", return_value={"generation": "parent", "revision": 2}),
              patch.object(server, "urlopen") as cdn):
            with self.assertRaisesRegex(server.Hold, "candidate_parent_changed"):
                native.publish(self.article, handoff, {"generation": "parent", "revision": 1})
            cdn.assert_not_called()

    def test_reader_proofs_hash_the_source_document_on_every_host(self):
        item = {field: {} for field in protocol.NOTEBOOK_FIELDS}
        item.update(title="Notebook", description="Example", data_meta={"editorial_locales": {"ko": {}}})
        article = {**self.article, "rendered_sha256": protocol.sha(protocol.canonical(item))}
        path = f"/webr/notebook/view/{article['uuid']}/"
        origins = []

        def request(origin, route, fields):
            if route == "/webr/ajax_get_notebook_data/":
                self.assertEqual(fields, {"notebook_id": article["uuid"], "source_only": "true"})
                origins.append(origin)
                return {"ok": True, "can_edit": False, "item": item}
            self.assertEqual((origin, fields["txt_search"]), (protocol.ORIGINS[0], item["title"]))
            return {"ok": True, "list": {"0": {"url": path, "title": item["title"]}}}

        with patch.object(server, "request_json", side_effect=request):
            server.check_readers(article)
            self.assertEqual(origins, list(protocol.ORIGINS))
            item["data_meta"] = {"editorial_locale": "ko"}
            with self.assertRaisesRegex(server.Hold, "reader_document"):
                server.check_readers(article)

    def test_interrupted_native_load_is_held_without_a_new_generation(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            state = {"state": "loading", "article_sha256": protocol.sha(protocol.canonical(self.article)),
                     "generation": "2026-12-16 01:00:00.123456"}
            with (patch.object(server, "ROOT", root), patch.object(server, "read_status", return_value=state),
                  patch.object(server, "save"), patch.object(server, "note") as note,
                  patch.object(server, "Native") as native):
                server.run_request({"operation": "load", "article": self.article})
            native.assert_not_called()
            note.assert_called_once_with(self.article, "reconcile_required", stage="interrupted_native_load",
                                         generation=state["generation"])

    def test_candidate_exchange_has_traverse_access_under_the_private_umask(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "outbox").mkdir()
            candidate = server.Native.__new__(server.Native)
            candidate.workspace = root
            for filename in ("loader-receipt.json", "candidate-cdn-projection.json", "candidate-public-rows.jsonl"):
                (root / filename).write_text("{}")
                (root / filename).chmod(0o600)
            before = os.umask(0o077)
            try:
                parent = {"generation": "2026-12-15 01:00:00.123456"}
                with (patch.object(server, "ROOT", root),
                      patch.object(server, "REQUESTER", os.geteuid()),
                      patch.object(server, "note") as note,
                      patch.object(candidate, "current_parent", return_value=parent) as current):
                    candidate.export(self.article, {"generation": "2026-12-16 01:00:00.123456",
                                                   "previous_generation": parent["generation"]})
                    current.assert_called_once_with(parent["generation"])
                    self.assertEqual(note.call_args.kwargs["parent_authority"], parent)
            finally:
                os.umask(before)
            directory = root / "outbox" / self.article["job_id"]
            self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o711)
            self.assertTrue(all(stat.S_IMODE(child.stat().st_mode) == 0o600 for child in directory.iterdir()))


if __name__ == "__main__":
    unittest.main()
