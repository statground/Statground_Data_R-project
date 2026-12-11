from __future__ import annotations

import contextlib
import hashlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from urllib import error as urllib_error
from urllib import parse as urllib_parse

sys.path.insert(0, str(Path(__file__).resolve().parent))
import webr_community_internal_audit as audit


class FakeResponse:
    status = 200

    def __init__(self, url: str, payload: bytes):
        self.url = url
        self.payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def geturl(self):
        return self.url

    def read(self, limit):
        return self.payload[:limit]


class InternalCommunityAuditTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.root.chmod(0o700)
        self.endpoints: list[str] = []
        for index, name in enumerate(audit.ENDPOINT_NAMES):
            path = self.root / f"{name}.xml"
            path.write_text(
                f"<clickhouse><host>db.local</host><port>{9000 + index}</port>"
                f"<password>xml-secret-{name}</password></clickhouse>",
                encoding="utf-8",
            )
            path.chmod(0o600)
            self.endpoints.append(f"{name}={path}")
        self.token = self.root / "reader.token"
        self.token.write_text("reader-secret-0123456789-abcdefgh", encoding="utf-8")
        self.token.chmod(0o600)
        self.inventory = self.root / "inventory.json"
        self.inventory.write_text(json.dumps({
            "schema": audit.INVENTORY_SCHEMA,
            "reader_inventory_revision": 1,
            "readers": [{
                "app_service": "web-r",
                "instance_id": "web-r-1",
                "inventory_endpoint": "http://127.0.0.1:8080/internal/book-publication/inventory",
                "url": "http://127.0.0.1:8080/internal/community-publication/transition",
                "token_file": str(self.token),
            }],
        }), encoding="utf-8")
        self.inventory.chmod(0o600)

    def args(self, *extra: str) -> list[str]:
        result = ["--clickhouse-client", sys.executable]
        if "--db-only" not in extra:
            result.extend(("--reader-inventory", str(self.inventory)))
        for endpoint in self.endpoints:
            result.extend(("--endpoint", endpoint))
        return [*result, *extra]

    def run_main(self, *extra: str) -> tuple[int, str, str]:
        stdout = io.StringIO()
        stderr = io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            result = audit.main(self.args(*extra))
        return result, stdout.getvalue(), stderr.getvalue()

    @staticmethod
    def db_success(command, **kwargs):
        return subprocess.CompletedProcess(command, 0, "1\n", "")

    def reader_success(self, request, **_kwargs):
        self.assertEqual(request.get_method(), "GET")
        self.assertIsNone(request.data)
        self.assertEqual(request.get_header("Authorization"), "Bearer reader-secret-0123456789-abcdefgh")
        nonce = urllib_parse.parse_qs(urllib_parse.urlsplit(request.full_url).query)["inventory_nonce"][0]
        payload = json.dumps({
            "format": audit.TRANSITION_INVENTORY_FORMAT,
            "app_service": "web-r",
            "domain": "community",
            "reader_instance": "web-r-1",
            "inventory_nonce": nonce,
            "phase": "steady",
            "admission_open": True,
            "inflight": 0,
        }).encode("utf-8")
        return FakeResponse(request.full_url, payload)

    def test_default_checks_four_constant_selects_and_one_authenticated_get(self) -> None:
        with mock.patch.object(audit.subprocess, "run", side_effect=self.db_success) as db, mock.patch.object(
            audit.HTTP_OPENER, "open", side_effect=self.reader_success
        ) as http:
            code, out, err = self.run_main()
        self.assertEqual(code, 0)
        self.assertFalse(err)
        self.assertEqual(json.loads(out), {
            "status": "audit_pass", "database_endpoint_count": 4,
            "reader_count": 1, "reader_get_checked": True, "publication_ready": False,
        })
        self.assertEqual(db.call_count, 4)
        self.assertEqual(http.call_count, 1)
        for call in db.call_args_list:
            command = call.args[0]
            self.assertEqual(command[1], "--config-file")
            self.assertEqual(command[-2:], ["--query", "SELECT 1 FORMAT TSVRaw"])
            self.assertEqual(call.kwargs["stderr"], subprocess.DEVNULL)
            self.assertNotIn("INSERT", " ".join(command))
            self.assertNotIn("SYSTEM SYNC", " ".join(command))

    def test_db_only_is_explicit_and_not_reported_as_full_audit(self) -> None:
        with mock.patch.object(audit.subprocess, "run", side_effect=self.db_success) as db, mock.patch.object(
            audit.HTTP_OPENER, "open"
        ) as http, mock.patch.object(audit, "reader_inventory") as inventory:
            code, out, err = self.run_main("--db-only")
        self.assertEqual(code, 0)
        self.assertFalse(err)
        self.assertEqual(json.loads(out)["status"], "db_connectivity_only")
        self.assertFalse(json.loads(out)["reader_get_checked"])
        self.assertEqual(json.loads(out)["reader_count"], 0)
        self.assertFalse(json.loads(out)["publication_ready"])
        self.assertEqual(db.call_count, 4)
        http.assert_not_called()
        inventory.assert_not_called()

    def test_db_only_ignores_even_a_supplied_missing_reader_inventory(self) -> None:
        missing = self.root / "missing-reader-inventory.json"
        with mock.patch.object(audit.subprocess, "run", side_effect=self.db_success) as db, mock.patch.object(
            audit, "reader_inventory"
        ) as inventory:
            code, out, err = self.run_main("--db-only", "--reader-inventory", str(missing))
        self.assertEqual(code, 0)
        self.assertFalse(err)
        self.assertEqual(json.loads(out)["status"], "db_connectivity_only")
        self.assertEqual(db.call_count, 4)
        inventory.assert_not_called()

    def test_full_audit_requires_reader_inventory_before_any_query(self) -> None:
        args = ["--clickhouse-client", sys.executable]
        for endpoint in self.endpoints:
            args.extend(("--endpoint", endpoint))
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), mock.patch.object(audit.subprocess, "run") as db:
            code = audit.main(args)
        self.assertEqual(code, 2)
        self.assertIn("reader inventory is required", stderr.getvalue())
        db.assert_not_called()

    def test_duplicate_xml_network_endpoint_blocks_before_any_query(self) -> None:
        second = self.root / "s1r2.xml"
        second.write_text(
            "<clickhouse><host>db.local</host><port>9000</port><password>xml-secret</password></clickhouse>",
            encoding="utf-8",
        )
        second.chmod(0o600)
        with mock.patch.object(audit.subprocess, "run") as db:
            code, out, err = self.run_main("--db-only")
        self.assertEqual(code, 2)
        self.assertFalse(out)
        self.assertIn("duplicate network endpoints", err)
        self.assertNotIn("xml-secret", err)
        db.assert_not_called()

    def test_unowned_mode_and_symlink_block_before_any_query(self) -> None:
        path = self.root / "s1r1.xml"
        path.chmod(0o644)
        with mock.patch.object(audit.subprocess, "run") as db:
            code, _out, err = self.run_main("--db-only")
        self.assertEqual(code, 2)
        self.assertIn("owner-only", err)
        db.assert_not_called()

        path.chmod(0o600)
        link = self.root / "linked.xml"
        link.symlink_to(path)
        self.endpoints[0] = f"s1r1={link}"
        with mock.patch.object(audit.subprocess, "run") as db:
            code, _out, err = self.run_main("--db-only")
        self.assertEqual(code, 2)
        self.assertIn("symlink", err)
        db.assert_not_called()

    def test_reader_token_permission_blocks_before_db_query(self) -> None:
        self.token.chmod(0o640)
        with mock.patch.object(audit.subprocess, "run") as db:
            code, _out, err = self.run_main()
        self.assertEqual(code, 2)
        self.assertIn("owner-only", err)
        db.assert_not_called()

    def test_reader_token_control_character_blocks_before_db_query(self) -> None:
        self.token.write_text("reader-secret-0123456789-abcdefgh\x01", encoding="utf-8")
        self.token.chmod(0o600)
        with mock.patch.object(audit.subprocess, "run") as db:
            code, _out, err = self.run_main()
        self.assertEqual(code, 2)
        self.assertIn("reader token is invalid", err)
        db.assert_not_called()

    def test_db_error_discards_raw_stderr_and_secret_values(self) -> None:
        def failed(command, **_kwargs):
            return subprocess.CompletedProcess(command, 1, "", "xml-secret-s1r1 reader-secret")

        with mock.patch.object(audit.subprocess, "run", side_effect=failed):
            code, out, err = self.run_main("--db-only")
        self.assertEqual(code, 2)
        self.assertFalse(out)
        self.assertIn("DB read failed", err)
        self.assertNotIn("xml-secret", err)
        self.assertNotIn("reader-secret", err)

    def test_reader_404_or_redirect_is_blocked_without_raw_response(self) -> None:
        def not_found(request, **_kwargs):
            raise urllib_error.HTTPError(request.full_url, 404, "reader-secret", {}, None)

        with mock.patch.object(audit.subprocess, "run", side_effect=self.db_success), mock.patch.object(
            audit.HTTP_OPENER, "open", side_effect=not_found
        ):
            code, out, err = self.run_main()
        self.assertEqual(code, 2)
        self.assertFalse(out)
        self.assertIn("reader inventory GET failed", err)
        self.assertNotIn("reader-secret", err)

        def redirected(request, **_kwargs):
            return FakeResponse("https://unexpected.example/redirect", b"reader-secret")

        with mock.patch.object(audit.subprocess, "run", side_effect=self.db_success), mock.patch.object(
            audit.HTTP_OPENER, "open", side_effect=redirected
        ):
            code, out, err = self.run_main()
        self.assertEqual(code, 2)
        self.assertFalse(out)
        self.assertIn("not a direct HTTP 200", err)
        self.assertNotIn("reader-secret", err)

    def test_reader_identity_nonce_and_steady_state_are_required(self) -> None:
        def mismatched(request, **_kwargs):
            payload = json.dumps({
                "format": audit.TRANSITION_INVENTORY_FORMAT,
                "app_service": "web-r", "domain": "community",
                "reader_instance": "web-r-1", "inventory_nonce": "wrong",
                "phase": "recovery_hold", "admission_open": False, "inflight": 0,
            }).encode("utf-8")
            return FakeResponse(request.full_url, payload)

        with mock.patch.object(audit.subprocess, "run", side_effect=self.db_success), mock.patch.object(
            audit.HTTP_OPENER, "open", side_effect=mismatched
        ):
            code, out, err = self.run_main()
        self.assertEqual(code, 2)
        self.assertFalse(out)
        self.assertIn("steady reader", err)

    def test_stable_reader_authority_requires_unchanged_distinct_epochs_and_agreement(self) -> None:
        first = {
            "web-r-1": ("ed161c35-e26b-44b8-85f0-2db70c28719f", "a" * 64),
            "web-r-2": ("f08e8583-3170-4107-8b56-a2c58ec0ab75", "a" * 64),
        }
        audit.check_stable_reader_authority(first, dict(first))
        drifted = {**first, "web-r-2": (first["web-r-2"][0], "b" * 64)}
        with self.assertRaisesRegex(audit.AuditError, "stable epochs"):
            audit.check_stable_reader_authority(first, drifted)
        with self.assertRaisesRegex(audit.AuditError, "same serving authority"):
            audit.check_stable_reader_authority(drifted, drifted)
        with self.assertRaisesRegex(audit.AuditError, "distinct epochs"):
            shared_epoch = {**first, "web-r-2": first["web-r-1"]}
            audit.check_stable_reader_authority(shared_epoch, shared_epoch)

    def test_reader_only_probe_twice_does_not_run_a_native_command(self) -> None:
        epoch_by_instance = {
            "web-r-1": "ed161c35-e26b-44b8-85f0-2db70c28719f",
            "web-r-2": "f08e8583-3170-4107-8b56-a2c58ec0ab75",
        }
        inventory = json.loads(self.inventory.read_bytes())
        reader = inventory["readers"][0]
        inventory["readers"].append({
            **reader, "instance_id": "web-r-2",
            "url": reader["url"].replace(":8080/", ":8081/"),
            "inventory_endpoint": reader["inventory_endpoint"].replace(":8080/", ":8081/"),
        })
        self.inventory.write_text(json.dumps(inventory), encoding="utf-8")
        nonces = set()

        def reader_response(request, **kwargs):
            payload = json.loads(self.reader_success(request, **kwargs).payload)
            if urllib_parse.urlsplit(request.full_url).port == 8081:
                payload["reader_instance"] = "web-r-2"
            payload["reader_epoch_uuid"] = epoch_by_instance[payload["reader_instance"]]
            payload["serving_authority_sha256"] = "a" * 64
            nonces.add(payload["inventory_nonce"])
            return FakeResponse(request.full_url, json.dumps(payload).encode())

        with mock.patch.object(audit.subprocess, "run") as db, mock.patch.object(
            audit.HTTP_OPENER, "open", side_effect=reader_response
        ):
            code, out, err = self.run_main("--readers-only", "--verify-stable-authority")
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(len(nonces), 4)
        self.assertTrue(json.loads(out)["stable_shared_authority"])
        self.assertFalse(json.loads(out)["publication_ready"])
        self.assertNotIn("a" * 64, out)
        db.assert_not_called()

    def test_owner_metadata_reports_a_stale_workflow_pin_without_values(self) -> None:
        manifest = {
            "schema": "web-r.community.owner-inputs.v1", "source_sha": "0" * 40,
            "sql_commit_sha": audit.runtime.SQL_SHA, "runner_name": audit.runtime.RUNNER_NAME,
            "workflow_sha256": "a" * 64, "materializer_sha256": "b" * 64,
            "reader_inventory_revision": 1,
            "files": {name: "1" * 64 for name in audit.runtime.OWNER_FILES},
        }
        receipt = audit.owner_manifest_checks(manifest, "c" * 64, "b" * 64)
        self.assertEqual([key for key, passed in receipt.items() if not passed], ["workflow_hash_matches"])
        with mock.patch.object(audit, "read_owner_manifest_checks", return_value=receipt), mock.patch.object(audit.subprocess, "run") as db:
            code, out, err = self.run_main("--owner-metadata")
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(json.loads(out), {"status": "owner_metadata_only", **receipt})
        db.assert_not_called()

    def test_owner_bundle_digest_check_verifies_bytes_without_returning_contents(self) -> None:
        manifest = {"files": {}}
        for name in audit.runtime.OWNER_FILES:
            content = f"private owner bytes for {name}".encode()
            path = self.root / name
            path.write_bytes(content)
            path.chmod(0o600)
            manifest["files"][name] = hashlib.sha256(content).hexdigest()
        manifest_bytes = json.dumps(manifest).encode()
        path = self.root / "manifest.json"
        path.write_bytes(manifest_bytes)
        path.chmod(0o600)

        with mock.patch.object(audit.runtime, "OWNER_INPUT_DIR", self.root), mock.patch.object(
            audit.runtime, "private_owner_directory", side_effect=lambda path: path.lstat()
        ):
            initial = audit.verify_owner_bundle_digests(manifest, manifest_bytes)
            (self.root / "reader-tokens.json").write_bytes(b"changed")
            changed = audit.verify_owner_bundle_digests(manifest, manifest_bytes)
            self.assertTrue(all(initial.values()))
            self.assertEqual([name for name, matched in changed.items() if not matched], ["reader-tokens.json"])
            path.write_bytes(b"changed")
            with self.assertRaisesRegex(audit.AuditError, "bundle changed"):
                audit.verify_owner_bundle_digests(manifest, manifest_bytes)

    def test_held_reader_proof_rejects_changed_workflow_before_reading_bundle(self) -> None:
        sources = {
            audit.PUBLISHER_WORKFLOW: b"changed",
            audit.PUBLISHER_MATERIALIZER: b"materializer",
        }
        with mock.patch.object(audit, "checked_owner_manifest", return_value=(self.root, sources, b"{}", {})), mock.patch.object(
            audit.subprocess, "check_output", side_effect=[b"pre-hold", b"hold"]
        ), mock.patch.object(audit.runtime, "private_owner_bytes") as private_bytes:
            with self.assertRaisesRegex(audit.AuditError, "exact held publisher"):
                audit.held_reader_inventory()
        private_bytes.assert_not_called()

    def test_held_reader_proof_observes_second_reader_when_first_is_unavailable(self) -> None:
        readers = [
            {"instance_id": "www", "url": "https://www.web-r.org/internal/community-publication/transition"},
            {"instance_id": "testgo", "url": "https://testgo.web-r.org/internal/community-publication/transition"},
        ]
        sample = {"testgo": ("ed161c35-e26b-44b8-85f0-2db70c28719f", "a" * 64)}
        with mock.patch.object(audit, "check_readers", side_effect=[audit.AuditError("GET blocked"), sample, sample]):
            report, stable = audit.held_reader_check(readers)
        self.assertFalse(stable)
        self.assertTrue(report["www_origin_present"])
        self.assertTrue(report["testgo_origin_present"])
        self.assertEqual(report["first_success_count"], 1)
        self.assertEqual(report["second_success_count"], 1)
        self.assertEqual(report["errors"], ["GET blocked"])
        self.assertFalse(report["publication_ready"])

    def test_native_readback_does_not_load_an_unpinned_sql_module(self) -> None:
        path = self.root / "publisher.py"
        path.write_text("raise AssertionError('must not import')", encoding="utf-8")
        with self.assertRaisesRegex(audit.AuditError, "exact pinned SQL publisher source"):
            audit.pinned_sql_module(path)

    def test_active_lease_check_requires_exact_four_endpoint_consensus(self) -> None:
        completed = {endpoint: [{"active_count": 0}] for endpoint in audit.ENDPOINT_NAMES}
        self.assertEqual(audit.check_active_lease_counts(completed), 0)
        completed["s2r2"] = [{"active_count": 1}]
        with self.assertRaisesRegex(audit.AuditError, "disagree"):
            audit.check_active_lease_counts(completed)
        del completed["s2r2"]
        with self.assertRaisesRegex(audit.AuditError, "requires all four"):
            audit.check_active_lease_counts(completed)


if __name__ == "__main__":
    unittest.main()
