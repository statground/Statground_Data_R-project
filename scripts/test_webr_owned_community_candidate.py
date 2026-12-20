"""Exercise the real SQL loader against its isolated four-endpoint fixture."""

from contextlib import nullcontext, redirect_stdout
from datetime import datetime, timedelta
from functools import partial
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
import runpy
import socket
import sys
from tempfile import TemporaryDirectory
from unittest import SkipTest, TestCase, main
from unittest.mock import Mock, patch

from export_community_cdn import GENERATION_ROW_FIELDS, derive_key, main as export_cdn
from owned_publication import Blocked, Conflict, Jobs
from verify_community_generation_cdn import decrypt_document
from webr_owned_community_admission import admit, captured_candidate, main as admit_cli
from webr_owned_community_candidate import candidate_directory, require_isolated_network, resume_candidate, store_candidate
from webr_community_publication_checkpoint import CheckpointError, verify_export


SOURCE = "a" * 40
KEY = b"s" * 32
SLOT = datetime.fromisoformat("2026-09-21T00:07:00+09:00")


def setUpModule():
    global SQL
    if {name for _, name in socket.if_nameindex()} != {"lo"}:
        raise SkipTest("the candidate writer test requires a loopback-only namespace")
    source = Path(os.environ.get("WEBR_TEST_SQL_SOURCE", Path(__file__).resolve().parents[1] / "statground-sql"))
    fixture = source / "docker-compose/50005_Clickhouse_Statground/tests/test_webr_community_generation_loader.py"
    if not fixture.is_file():
        raise SkipTest("the matching Statground_SQL loader fixture is required")
    SQL = runpy.run_path(str(fixture))


class CandidateStoreTest(TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.jobs = Jobs(root / "state", native_admission=True)
        self.publisher, self.loader_module = SQL["publisher"], SQL["module"]
        source = SQL["source_row"](source="rcommunity", category_url="rcommunity",
                                   identity="rcommunity\x00stable", url="/community/read/example/")

        self.source = source

        class FixtureClient(SQL["FakeClient"]):
            def query(self, endpoint, sql, params=None):
                if sql == SQL["publisher"].EVIDENCE_SQL and endpoint not in self.proof_rows:
                    return []
                if sql == SQL["module"].CURRENT_SNAPSHOT_SQL and endpoint in self.snapshot_rows:
                    return [
                        {name: str(value) if type(value) is int else value for name, value in row.items()}
                        for row in self.snapshot_rows[endpoint]
                        if row["generation_id"] == params["generation"]
                    ] or super().query(endpoint, sql, params)
                return super().query(endpoint, sql, params)

            def snapshot_evidence(self, endpoint, generation):
                evidence = super().snapshot_evidence(endpoint, generation)
                evidence["cdn_identity_hash"] = sha256(source["uuid"].encode()).hexdigest()
                return evidence

        self.database = FixtureClient()
        self.database.source_scans = [[dict(source)] for _ in range(8)]
        endpoints = list(self.database.endpoints.values())
        parent = self.publisher.Publisher(self.database, endpoints).latest_state().authority()
        self.loader, self.candidate, plan = captured_candidate(
            self.loader_module, self.publisher, self.database, endpoints, parent)
        self.evidence = {
            "scope": "native-isolated-test", "candidate_plan": plan,
            "parent_authority_sha256": self.publisher.canonical_json_hash(parent),
        }
        selected = next(row for row in self.candidate.rows if row["uuid"] == source["uuid"])
        row = {name: selected[name] for name in GENERATION_ROW_FIELDS
               if name not in {"published_at", "deduped_item_count", "updated_at"}}
        row.update(published_at=selected["created_at"][:19], updated_at="",
                   deduped_item_count=selected["cnt_read"])
        self.client = root / "clickhouse-client"
        self.client.write_text("#!/usr/bin/python3\nprint(" + repr(json.dumps(row)) + ")\n")
        self.client.chmod(0o700)
        self.config = root / "s1r1.xml"
        self.config.write_text("<test/>")
        self.config.chmod(0o600)

    def store(self, job):
        return store_candidate(self.jobs, KEY, job, self.evidence, self.candidate, self.loader,
                               self.loader_module, self.publisher, self.client, self.config)

    def recover(self, job):
        return store_candidate(self.jobs, KEY, job, None, None, self.loader,
                               self.loader_module, self.publisher, self.client, self.config)

    def test_fixture_snapshot_and_public_handoff_are_loaded_once(self):
        read = Mock(return_value=self.evidence)
        first, created = admit(self.jobs, KEY, SOURCE, SLOT, SLOT, read, prepare=self.store)
        self.assertTrue(created)
        self.assertEqual("applied", first["state"])
        self.assertEqual((first, False), admit(self.jobs, KEY, SOURCE, SLOT, SLOT, read, prepare=self.store))
        read.assert_called_once_with()
        inserts = [c for c in self.database.calls if c[0] == "insert_local"]
        self.assertEqual(8, len(inserts))
        for table in (self.publisher.SNAPSHOT, self.publisher.PROOF):
            self.assertEqual(set(self.publisher.ENDPOINT_NAMES), {c[1] for c in inserts if c[2] == table})

        root = candidate_directory(self.jobs, first)
        cdn_root = root.parent.parent / "cdn"
        cdn_root.mkdir(mode=0o700)
        key_path = self.jobs.root / "receipt.key"
        key_path.write_bytes(KEY)
        key_path.chmod(0o600)
        output = StringIO()
        parent_hash = self.evidence["parent_authority_sha256"]
        export_argv = [
            "export_community_cdn.py", "--cdn-root", str(cdn_root),
            "--owner-candidate", str(self.jobs.root), str(key_path), first["job_id"],
        ]
        workshop_rows = {
            "community_workshop": [{"uuid": "rconf-user-2026", "slug": "rconf-user-2026",
                                    "title": "useR! 2026", "active": 1, "starts_at": "2026-07-01 00:00:00"}],
            "community_workshop_post": [{"external_id": "fixture", "title": "useR! 2026 update",
                                         "canonical_url": "https://example.org/user2026/"}],
        }
        with (patch.object(sys, "argv", export_argv), redirect_stdout(output),
              patch("export_community_cdn.load_env", return_value={"R_ECOSYSTEM_CONTENT_KEY": "test-content-key"}),
              patch("export_community_cdn.fetch_json_rows",
                    side_effect=lambda env, sql, query_name: workshop_rows.get(query_name, [])) as fetch,
              patch("community_workshop_cdn.live_covers", return_value=(parent_hash, {})) as covers,
              patch("community_locale_cdn.retained_locale_documents", return_value=({}, {}, {}))):
            self.assertEqual(0, export_cdn())
        self.assertEqual({"community_workshop", "community_workshop_event", "community_workshop_post"},
                         {call.kwargs["query_name"] for call in fetch.call_args_list})
        self.assertEqual(2, covers.call_count)
        self.assertEqual(parent_hash, json.loads(output.getvalue())["locale_parent_authority"])
        index = "community/ko/index.json"
        manifest = json.loads(decrypt_document((cdn_root / index).read_bytes(), derive_key("test-content-key"),
                                               index, "ko", 64 << 10))
        self.assertEqual(self.candidate.generation, manifest["generation"])
        self.assertEqual({self.source["uuid"]}, manifest["items"].keys())
        proof = json.loads((cdn_root / "community/ko/generation-proof.json").read_bytes())
        self.assertEqual(self.evidence["candidate_plan"]["cdn_item_count"], proof["item_count"])
        parent = json.loads((root / "locale-parent.json").read_bytes())
        report = json.loads(output.getvalue())
        checkpoint = verify_export(self.candidate.generation, parent, report, proof)
        self.assertEqual(parent_hash, checkpoint["parent_authority_sha256"])
        self.assertEqual(1, checkpoint["generation_item_count"])
        with self.assertRaisesRegex(CheckpointError, "export_parent_changed"):
            verify_export(self.candidate.generation, {**parent, "fence_token": 0}, report, proof)
        with self.assertRaisesRegex(CheckpointError, "workshop_export"):
            verify_export(self.candidate.generation, parent, {**report, "workshop_post_count": 0}, proof)
        with (root / "candidate-public-rows.jsonl").open("ab") as changed:
            changed.write(b"\n")
        with (patch.object(sys, "argv", export_argv),
              patch("export_community_cdn.fetch_json_rows") as fetch,
              patch("export_community_cdn.write_json_atomic") as write,
              self.assertRaisesRegex(SystemExit, "handoff_bytes_changed")):
            export_cdn()
        fetch.assert_not_called()
        write.assert_not_called()
        with self.assertRaisesRegex(Blocked, "handoff_bytes_changed"):
            admit(self.jobs, KEY, SOURCE, SLOT, SLOT, read, prepare=self.store)
        self.assertEqual(8, sum(call[0] == "insert_local" for call in self.database.calls))

    def test_one_different_endpoint_leaves_unknown_intent_and_no_handoff(self):
        self.database.mixed_endpoint = "s2r2"
        read = Mock(return_value=self.evidence)
        admitted, _ = admit(self.jobs, KEY, SOURCE, SLOT, SLOT, read)
        with self.assertRaisesRegex(Blocked, "native_load_unconfirmed"):
            admit(self.jobs, KEY, SOURCE, SLOT, SLOT, read, prepare=self.store)
        with self.assertRaisesRegex(Blocked, "load_outcome_unknown"):
            admit(self.jobs, KEY, SOURCE, SLOT, SLOT, read, prepare=self.store)
        self.assertFalse((candidate_directory(self.jobs, admitted) / "candidate-handoff.json").exists())
        self.assertEqual(4, sum(call[0] == "insert_local" for call in self.database.calls))

    def test_already_sealed_candidate_resumes_after_sqlite_update_failure(self):
        admitted, _ = admit(self.jobs, KEY, SOURCE, SLOT, SLOT, lambda: self.evidence)
        with patch.object(self.jobs, "advance", side_effect=Conflict("fixture interruption")):
            with self.assertRaises(Conflict):
                self.store(admitted)
        recovered = resume_candidate(self.jobs, KEY, admitted)
        self.assertEqual("applied", recovered["state"])
        self.assertEqual(8, sum(call[0] == "insert_local" for call in self.database.calls))

    def test_completed_load_recovers_after_the_source_slot_without_rescanning(self):
        read = Mock(return_value=self.evidence)
        admitted, _ = admit(self.jobs, KEY, SOURCE, SLOT, SLOT, read)
        with patch("webr_owned_community_candidate.dump_rows", side_effect=SystemExit):
            with self.assertRaises(SystemExit):
                self.store(admitted)
        self.assertFalse(candidate_directory(self.jobs, admitted).exists())
        before = len(self.database.calls)
        key_path = self.config.with_name("receipt-key")
        key_path.write_bytes(KEY)
        key_path.chmod(0o600)
        argv = ["webr_owned_community_admission.py", "--source-sha", SOURCE, "--state", str(self.jobs.root),
                "--receipt-key", str(key_path), "--client-archive", str(self.client),
                "--run-key", SLOT.isoformat(), "--prepare-isolated"]
        output = StringIO()
        stage = partial(store_candidate, admitted=None, candidate=None, loader=self.loader,
                        loader_module=self.loader_module, publisher=self.publisher,
                        client=self.client, config=self.config)
        with (patch.object(sys, "argv", argv), redirect_stdout(output),
              patch("webr_owned_community_admission.active_slot", return_value=SLOT + timedelta(minutes=30)),
              patch("webr_owned_community_admission.observe", return_value=nullcontext((None, stage))) as observe):
            self.assertEqual(0, admit_cli())
        observe.assert_called_once_with(SOURCE, self.jobs.root, self.client, isolated=True, generation=None,
                                        recovering=True)
        result = json.loads(output.getvalue())
        self.assertFalse(result["created"])
        self.assertEqual("applied", result["state"])
        self.assertEqual("applied", self.jobs.get(admitted["job_id"])["state"])
        read.assert_called_once_with()
        after = self.database.calls[before:]
        self.assertEqual(set(self.publisher.ENDPOINT_NAMES),
                         {call[1] for call in after if call[2] == self.publisher.EVIDENCE_SQL})
        self.assertNotIn(self.loader_module.SOURCE_SQL, [call[2] for call in after])
        self.assertEqual(8, sum(call[0] == "insert_local" for call in self.database.calls))

    def test_different_snapshot_bytes_cannot_resume_even_when_the_proofs_agree(self):
        admitted, _ = admit(self.jobs, KEY, SOURCE, SLOT, SLOT, lambda: self.evidence)
        with patch("webr_owned_community_candidate.dump_rows", side_effect=SystemExit):
            with self.assertRaises(SystemExit):
                self.store(admitted)
        self.database.snapshot_rows[self.loader.coordinator][0]["title"] = "changed after storage"
        with self.assertRaisesRegex(Blocked, "stored_snapshot_changed"):
            self.recover(admitted)
        self.assertFalse(candidate_directory(self.jobs, admitted).exists())
        self.assertEqual(8, sum(call[0] == "insert_local" for call in self.database.calls))

    def test_external_network_cannot_write_candidate(self):
        admitted, _ = admit(self.jobs, KEY, SOURCE, SLOT, SLOT, lambda: self.evidence)
        with patch("webr_owned_community_candidate.socket.if_nameindex", return_value=[(1, "lo"), (2, "eth0")]):
            with self.assertRaisesRegex(Blocked, "isolated_network"):
                self.store(admitted)
        self.assertFalse(candidate_directory(self.jobs, admitted).exists())
        self.assertFalse(any(call[0] == "insert_local" for call in self.database.calls))

    def test_positive_cases_run_without_external_interfaces(self):
        require_isolated_network()


if __name__ == "__main__":
    main()
