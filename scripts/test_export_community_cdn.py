import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from export_community_cdn import (
    GENERATION_PROOF_SCHEMA,
    CANDIDATE_PROJECTION_SCHEMA,
    POSIT_COMMUNITY_EVENTS_ID,
    R_PROJECT_CONFERENCE_ID,
    add_r_project_conference_fallbacks,
    apply_reviewed_workshop_covers,
    candidate_projection_item,
    candidate_projection_json_bytes,
    community_generation_proof,
    digest_sql,
    encrypt_document,
    generation_community_item,
    generation_community_sql,
    go_canonical_json_bytes,
    load_candidate_json,
    load_generation_rows_file,
    main,
    NOTEBOOK_BOT_UUID,
    NOTEBOOK_LIST_LOCALE_SCHEMA,
    notebook_display_documents,
    notebook_sql,
    normalize_generation,
    verify_candidate_evidence,
    workshop_event_item,
    workshop_event_sql,
    workshop_catalog_item,
    workshop_export_proof,
)


class CommunityCDNExportTest(unittest.TestCase):
    def test_retained_workshop_cover_uses_the_active_commit_when_worktree_has_no_assets(self):
        from community_workshop_cdn import workshop_cover_documents
        from owned_publication import Blocked

        body = b"RIFFabcdWEBPapproved"
        path = f"community/ko/workshop/covers/{hashlib.sha256(body).hexdigest()}.webp"
        token = "a" * 64
        parent_revision = "b" * 40
        assets = {"event": {"uuid": "event", "path": path, "alt": "행사 표지"}}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            items = {"event": {"slug": "event", "uuid": "event", "active": True}}
            with (patch("community_workshop_cdn.live_covers", return_value=(token, assets)) as live,
                  patch("community_workshop_cdn.source_file", return_value=body) as blob):
                self.assertEqual(workshop_cover_documents(
                    root, items, {}, token, parent_revision=parent_revision,
                ), {path: body})
                self.assertEqual(items["event"]["cover_image_alt"], "행사 표지")
                blob.assert_called_once_with(root, parent_revision, path)
                live.side_effect = [(token, assets), ("c" * 64, assets)]
                with self.assertRaisesRegex(Blocked, "inheritance_parent_changed"):
                    workshop_cover_documents(root, items, {}, token, parent_revision=parent_revision)

    def test_reviewed_cover_updates_the_existing_item_and_detail_only(self) -> None:
        items = {}
        payloads = {}
        add_r_project_conference_fallbacks(items, payloads, {}, "ko")
        items["rconf-r-summit-2015"]["cover_image_url"] = "https://example.org/official.webp"
        items["rconf-user-2027"] = {
            "source_id": "other:source",
            "canonical_url": "https://user2027.r-project.org/",
            "cover_image_url": "",
        }
        original_ids = set(items)
        apply_reviewed_workshop_covers(items)
        cover = items["rconf-dsc-2005"]["cover_image_url"]
        self.assertTrue(cover.endswith("/rconf-dsc-2005-d4a9774b7886.webp"))
        self.assertEqual(payloads["workshop:rconf-dsc-2005"][1]["workshop"]["cover_image_url"], cover)
        self.assertEqual(items["rconf-r-summit-2015"]["cover_image_url"], "https://example.org/official.webp")
        self.assertEqual(items["rconf-user-2027"]["cover_image_url"], "")
        self.assertEqual(set(items), original_ids)

    def test_pin_legacy_workshop_covers_only_for_the_same_live_records(self):
        base = "https://cdn.jsdelivr.net/gh/statground/web-R_CDN"
        commit = "8bfc72fc6773ccd8476a0dc2bd873d9aec936ef5"
        cases = {
            "f1e1df1b-8b78-4200-8c66-9cc1e1aee901": ("propensity-score-2024", "event_20240127.png"),
            "1a2dcd2a-5a51-4e9f-9c6a-5ea1e2a92f01": (
                "survival-analysis-r", "476312889_646268311305865_3227690763991547991_n.jpg",
            ),
        }
        items = {
            uid: workshop_catalog_item({
                "uuid": uid, "slug": slug, "active": True, "title": "Existing title",
                "starts_at": "2024-01-27 10:00:00", "updated_at": "2024-01-29 00:00:00",
                "cover_image_url": f"{base}@master/images/banner/{filename}",
            }, "ko")
            for uid, (slug, filename) in cases.items()
        }
        first, second = cases
        unrelated = "ec669cdb-0397-4bcd-9235-2885ebec6531"
        items[unrelated] = {**items[first], "uuid": unrelated}
        expected = {
            **{uid: {**items[uid], "cover_image_url": f"{base}@{commit}/images/banner/{filename}"}
               for uid, (_, filename) in cases.items()},
            unrelated: dict(items[unrelated]),
        }
        apply_reviewed_workshop_covers(items)
        apply_reviewed_workshop_covers(items)
        self.assertEqual(items, expected)

        candidates = {
            first: {**items[first], "slug": "new-slug",
                    "cover_image_url": f"{base}@master/images/banner/{cases[first][1]}"},
            second: {**items[second], "cover_image_url": "https://example.org/newly-approved.png"},
        }
        unchanged = {uid: dict(item) for uid, item in candidates.items()}
        apply_reviewed_workshop_covers(candidates)
        self.assertEqual(candidates, unchanged)

    def test_notebook_display_is_complete_and_bound_to_the_admitted_source(self) -> None:
        from r_ecosystem_locales import SUPPORTED_LANGUAGES

        uid = "00000000-0000-0000-0000-000000000003"
        item = {
            "uuid": uid, "source": "notebook", "user_uuid": NOTEBOOK_BOT_UUID,
            "title": "제목", "description": "요약", "content": "요약",
            "published_at": "2026-12-16 03:00:00", "updated_at": "2026-12-16 03:05:00",
            "url": f"/webr/notebook/view/{uid}/",
        }
        manifest = {"generation": "2026-12-15 18:10:00.000000", "content_hash": "b" * 64, "items": {uid: item}}
        source = {
            **item, "editorial_schema": "webr.editorial-notebook-locales.v1", "editorial_source_sha256": "a" * 64,
            "editorial_display": [[lang, f"{lang} 제목", f"{lang} 요약"] for lang in SUPPORTED_LANGUAGES],
        }
        docs = notebook_display_documents(manifest, [source])
        self.assertEqual(tuple(docs), SUPPORTED_LANGUAGES)
        self.assertEqual(docs["ru"], {
            "schema": NOTEBOOK_LIST_LOCALE_SCHEMA, "language": "ru", "generation": manifest["generation"],
            "content_hash": manifest["content_hash"],
            "items": {uid: {"source_sha256": "a" * 64, "title": "ru 제목", "summary": "ru 요약"}},
        })
        self.assertEqual(notebook_display_documents(manifest, [{**source, "updated_at": "different"}]), {})
        self.assertEqual(notebook_display_documents({**manifest, "items": {}}, [source]), {})
        with self.assertRaisesRegex(SystemExit, "complete locale"):
            notebook_display_documents(manifest, [{**source, "editorial_display": source["editorial_display"][:-1]}])
        query = notebook_sql(0, display_ids=[uid])
        self.assertIn(f"AND uuid IN (toUUID('{uid}'))", query)
        self.assertIn("JSONExtractKeysAndValuesRaw", query)
        self.assertIn("AND coalesce(n.share, 0) = 1", query)
        self.assertNotIn("editorial_locales", notebook_sql(0))

    def test_editorial_handoff_uses_the_exact_current_parent_and_component_bytes(self) -> None:
        from community_editorial_handoff import SCHEMA, read_handoff
        from owned_publication import Blocked

        original = {"locales": {"test_job_id": "a" * 64}, "covers": {"test_job_id": "b" * 64}}
        current = "c" * 64
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            components = {}
            for kind, settings in original.items():
                path = root / (kind + ".json")
                path.write_text(json.dumps(settings))
                path.chmod(0o600)
                components[kind] = {"file": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
            manifest = {"schema": SCHEMA, "expected_community_authority": current, "inputs": components}
            candidate = root / "editorial-handoff.json"
            candidate.write_text(json.dumps(manifest))
            candidate.chmod(0o600)

            settings, report = read_handoff(candidate, current)
            self.assertEqual(settings, original)
            self.assertEqual(report["editorial_handoff_status"], "selected")
            self.assertEqual(report["editorial_handoff_sha256"], hashlib.sha256(candidate.read_bytes()).hexdigest())

            (root / "covers.json").write_text("{}")
            with self.assertRaisesRegex(Blocked, "handoff_digest"):
                read_handoff(candidate, current)
            held, report = read_handoff(candidate, "d" * 64)
            self.assertEqual(held, {})
            self.assertEqual(report["editorial_handoff_status"], "parent_changed")

            manifest["inputs"]["covers"]["file"] = "../covers.json"
            candidate.write_text(json.dumps(manifest))
            with self.assertRaisesRegex(Blocked, "handoff_selection"):
                read_handoff(candidate, current)

    def test_workshop_covers_stage_and_survive_subsequent_exports(self) -> None:
        from community_workshop_cdn import workshop_cover_documents
        from owned_publication import Blocked

        uid = "rconf-user-2004"
        cover = b"RIFF0000WEBPknown-cover"
        path = f"community/ko/workshop/covers/{hashlib.sha256(cover).hexdigest()}.webp"
        descriptor = {"uuid": uid, "path": path, "alt": "강연장 그림"}
        original = {"uuid": uid, "slug": uid, "active": True, "title": "useR! 2004"}
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            items = {uid: dict(original)}
            approved = {uid: {**descriptor, "bytes": cover}}
            self.assertEqual(workshop_cover_documents(root, items, approved), {path: cover})
            self.assertEqual(items[uid], {**original, "cover_image_path": path, "cover_image_alt": descriptor["alt"]})
            with self.assertRaisesRegex(Blocked, "existing_identity"):
                workshop_cover_documents(root, {}, approved)
            target = root / path
            target.parent.mkdir(parents=True)
            target.write_bytes(cover)
            items = {uid: dict(original)}
            with patch("community_workshop_cdn.live_covers", return_value=("a" * 64, {uid: descriptor})) as parents:
                self.assertEqual(workshop_cover_documents(root, items, {}), {path: cover})
                self.assertEqual(items[uid]["cover_image_path"], path)
                self.assertEqual(parents.call_count, 2)
                parents.side_effect = [("a" * 64, {uid: descriptor}), ("b" * 64, {})]
                with self.assertRaisesRegex(Blocked, "inheritance_parent_changed"):
                    workshop_cover_documents(root, {uid: dict(original)}, {})

    def test_workshop_source_query_includes_exact_posit_event_tag(self) -> None:
        query = workshop_event_sql(0)
        self.assertIn("tags_json,", query)
        self.assertIn("source_id = 'community:posit:events'", query)
        self.assertIn("platform = 'posit-community'", query)
        self.assertIn("has(JSONExtract(tags_json, 'Array(String)'), 'Conferences & Events')", query)
        self.assertIn("FROM Data_R_Community_Service.v_r_community_latest_dedup", query)

    def test_posit_tagged_event_keeps_stable_identity_and_ignores_unrelated_topics(self) -> None:
        row = {
            "external_id": "forum-topic-123",
            "source_id": "community:posit:latest-r-filtered",
            "source_name": "Posit Community",
            "source_type": "community_forum",
            "platform": "posit-community",
            "tags_json": '["R", "Conferences & Events"]',
            "source_url": "https://forum.posit.co/latest",
            "canonical_url": "https://forum.posit.co/t/workshop/123",
            "title": "R workshop on health data",
            "summary": "A conference category workshop",
            "published_at": "2026-09-20 12:00:00",
            "collected_at": "2026-09-21 12:00:00",
        }
        item = workshop_event_item(row, "ko")
        expected = "posit-event-" + hashlib.sha256(b"posit-community-event:forum-topic-123").hexdigest()[:24]
        self.assertEqual(item["uuid"], expected)
        self.assertEqual(item["board_key"], expected)
        self.assertEqual(item["source_id"], row["source_id"])
        self.assertEqual(item["canonical_url"], row["canonical_url"])
        self.assertEqual(item["language"], "ko")
        self.assertTrue(item["active"])
        for invalid in (
            {**row, "tags_json": '["R"]'},
            {**row, "tags_json": "invalid-json"},
            {**row, "external_id": ""},
            {**row, "platform": "unrelated"},
        ):
            with self.subTest(invalid=invalid):
                self.assertEqual(workshop_event_item(invalid, "ko"), {})
        direct_source = {**row, "source_id": POSIT_COMMUNITY_EVENTS_ID, "tags_json": "[]"}
        self.assertEqual(workshop_event_item(direct_source, "ko")["uuid"], expected)

    def test_curated_conferences_fill_only_missing_verified_manifest_ids(self) -> None:
        existing = {"rconf-dsc-2018": {"uuid": "rconf-dsc-2018", "source_id": "collected"}}
        payloads: dict[str, tuple[str, dict[str, object]]] = {}
        add_r_project_conference_fallbacks(existing, payloads, {}, "ko")
        self.assertEqual(existing["rconf-dsc-2018"]["source_id"], "collected")
        self.assertEqual(
            set(existing),
            {"rconf-dsc-2005", "rconf-dsc-2018", "rconf-dsc-2019", "rconf-dsc-2020", "rconf-r-summit-2015"},
        )
        self.assertEqual(len(payloads), 4)
        for key, item in existing.items():
            if key == "rconf-dsc-2018":
                continue
            self.assertEqual(item["uuid"], key)
            self.assertEqual(item["board_key"], key)
            self.assertEqual(item["source_id"], R_PROJECT_CONFERENCE_ID)
            self.assertTrue(item["canonical_url"].startswith("https://www.r-project.org/"))
            self.assertEqual(item["path"], f"community/ko/workshop/curated/{key}.json")
            self.assertEqual(payloads["workshop:" + key][1]["workshop"], item)
        for key in ("rconf-dsc-2019", "rconf-dsc-2020"):
            self.assertEqual(existing[key]["starts_at"], "")
            self.assertEqual(existing[key]["ends_at"], "")

    def test_non_korean_export_fails_before_loading_secrets_or_data(self) -> None:
        for language in ("en", "zh-Hant"):
            with self.subTest(language=language), patch(
                "sys.argv", ["export_community_cdn.py", "--language", language, "--env", "/missing-secret-env"]
            ), self.assertRaisesRegex(SystemExit, "only a Korean source contract"):
                main()

    def test_digest_export_uses_generation_timestamp_as_publication_time(self) -> None:
        query = digest_sql(10)

        self.assertIn(
            "formatDateTime(d.created_at, '%Y-%m-%d %H:%i:%S', 'Asia/Seoul') AS published_at",
            query,
        )
        self.assertNotIn(
            "concat(toString(digest_date), ' 23:59:00') AS published_at",
            query,
        )

    def test_generation_requires_exact_utc_microseconds(self) -> None:
        exact = "2026-09-20 14:20:30.123456"
        self.assertEqual(normalize_generation(exact), exact)
        for invalid in (
            "2026-09-20 14:20:30",
            "2026-09-20 14:20:30.1",
            "2026-09-20T14:20:30.123456Z",
            "2026-02-30 14:20:30.123456",
            "2026-09-20 14:20:30.123456' OR 1=1",
        ):
            with self.subTest(invalid=invalid), self.assertRaises(SystemExit):
                normalize_generation(invalid)

    def test_generation_query_reads_only_the_exact_completed_snapshot_subset(self) -> None:
        generation = "2026-09-20 14:20:30.123456"
        query = generation_community_sql(generation, 25)

        self.assertIn("FROM mart_webr.community_feed_snapshot_v1_local", query)
        self.assertIn(
            f"generation_id = toDateTime64('{generation}', 6, 'UTC')", query
        )
        for predicate in (
            "tombstone = 0",
            "article_active = 1",
            "user_blocked = 0",
            "user_active = 1",
            "is_secret = 0",
            "language_code = 'ko'",
            "category_url IN ('rcommunity', 'notebook')",
        ):
            self.assertIn(predicate, query)
        self.assertIn("ORDER BY uuid\nLIMIT 25\nFORMAT JSONEachRow", query)
        self.assertNotIn("v_r_community_daily_digest_latest", query)
        self.assertNotIn("v_d1_notebook", query)

    def test_generation_item_has_the_exact_go_manifest_shape(self) -> None:
        item = generation_community_item(self.generation_row(), "ko")

        self.assertEqual(
            set(item),
            {
                "uuid", "kind", "language", "published_at", "updated_at", "path",
                "base_url", "source", "user_uuid", "user_nickname", "user_role",
                "category", "category_url", "category_url_sub", "source_type",
                "source_id", "source_name", "platform", "title", "summary",
                "content", "source_items_json", "url", "deduped_item_count",
            },
        )
        self.assertEqual(item["kind"], "rcommunity")
        self.assertEqual(item["summary"], "내용")
        self.assertEqual(item["content"], "내용")
        self.assertEqual(item["deduped_item_count"], 3)

    def test_generation_proof_matches_go_canonical_json_golden(self) -> None:
        generation = "2026-09-20 14:20:30.123456"
        row = self.generation_row()
        item = generation_community_item(row, "ko")
        item["path"] = "community/ko/rcommunity/2026/09/x.json"
        items = {item["uuid"]: item}

        proof = community_generation_proof(generation, items, [row])

        self.assertEqual(
            proof,
            {
                "schema": GENERATION_PROOF_SCHEMA,
                "generation": generation,
                "complete": True,
                "item_count": 1,
                "identity_hash": "7ac1b8d7010bb6cd3a3e84e7f90136b880bbc899e428ece49333372911ab9052",
                "content_hash": "3de6d2d936b33a65c279792a489cdec673e48ed4e0f49b4524fd3de3bae9ed60",
                "withdrawal_revision": 700,
                "account_authority_revision": 701,
                "category_authority_revision": 702,
            },
        )
        encoded = go_canonical_json_bytes(items)
        self.assertEqual(hashlib.sha256(encoded).hexdigest(), proof["content_hash"])
        self.assertIn("<테스트>&".encode(), encoded)
        escaped = go_canonical_json_bytes({"value": "a\u2028b\u2029c"})
        self.assertIn(b"\\u2028", escaped)
        self.assertIn(b"\\u2029", escaped)
        self.assertNotIn("\u2028".encode(), escaped)

    def test_generation_proof_rejects_partial_or_mixed_authority(self) -> None:
        row = self.generation_row()
        item = generation_community_item(row, "ko")
        item["path"] = "community/ko/rcommunity/2026/09/x.json"
        items = {item["uuid"]: item}
        generation = "2026-09-20 14:20:30.123456"

        with self.assertRaisesRegex(SystemExit, "empty or contains invalid"):
            community_generation_proof(generation, {}, [row])
        second_row = {
            **row,
            "uuid": "00000000-0000-0000-0000-000000000002",
            "account_authority_revision": 999,
        }
        second_item = generation_community_item(second_row, "ko")
        second_item["path"] = "community/ko/rcommunity/2026/09/y.json"
        mixed = [row, second_row]
        with self.assertRaisesRegex(SystemExit, "mixes authority revisions"):
            community_generation_proof(
                generation, {**items, second_item["uuid"]: second_item}, mixed
            )

    def test_generation_export_requires_exact_loaded_candidate_content(self) -> None:
        row = self.generation_row()
        item = generation_community_item(row, "ko")
        item["path"] = "community/ko/rcommunity/2026/09/x.json"
        proof = community_generation_proof("2026-09-20 14:20:30.123456", {item["uuid"]: item}, [row])
        receipt = {
            "status": "candidate_loaded",
            "generation": proof["generation"],
            "source_sha256": "a" * 64,
            "row_count": 2,
            "visible_row_count": 1,
            "cdn_item_count": proof["item_count"],
            "cdn_identity_hash": proof["identity_hash"],
            "withdrawal_revision": proof["withdrawal_revision"],
            "account_authority_revision": proof["account_authority_revision"],
            "category_authority_revision": proof["category_authority_revision"],
        }
        projection = {
            "schema": CANDIDATE_PROJECTION_SCHEMA,
            "generation": proof["generation"],
            "source_sha256": receipt["source_sha256"],
            "item_count": proof["item_count"],
            "identity_hash": proof["identity_hash"],
            "withdrawal_revision": proof["withdrawal_revision"],
            "account_authority_revision": proof["account_authority_revision"],
            "category_authority_revision": proof["category_authority_revision"],
            "items": {
                row["uuid"]: hashlib.sha256(
                    candidate_projection_json_bytes(candidate_projection_item(row))
                ).hexdigest(),
            },
        }

        def seal() -> None:
            projection["projection_sha256"] = hashlib.sha256(
                candidate_projection_json_bytes({key: value for key, value in projection.items() if key != "projection_sha256"})
            ).hexdigest()

        seal()
        receipt["cdn_projection_sha256"] = projection["projection_sha256"]
        verify_candidate_evidence(proof, [row], receipt, projection)

        changed_row = {**row, "title": "A changed title"}
        with self.assertRaisesRegex(SystemExit, "source row differs"):
            verify_candidate_evidence(proof, [changed_row], receipt, projection)

        projection["withdrawal_revision"] += 1
        seal()
        with self.assertRaisesRegex(SystemExit, "authority revision differs"):
            verify_candidate_evidence(proof, [row], receipt, projection)

        projection["withdrawal_revision"] -= 1
        seal()
        receipt["cdn_identity_hash"] = "b" * 64
        with self.assertRaisesRegex(SystemExit, "identities differ"):
            verify_candidate_evidence(proof, [row], receipt, projection)

        receipt["cdn_identity_hash"] = proof["identity_hash"]
        receipt["cdn_projection_sha256"] = "c" * 64
        with self.assertRaisesRegex(SystemExit, "loader receipt"):
            verify_candidate_evidence(proof, [row], receipt, projection)

    def test_candidate_projection_file_is_owner_only_and_rejects_duplicate_keys(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            candidate = root / "candidate.json"
            candidate.write_text('{"schema":"x","schema":"y"}', encoding="utf-8")
            candidate.chmod(0o600)
            with self.assertRaisesRegex(SystemExit, "duplicate JSON key"):
                load_candidate_json(candidate, 1024, owner_only=True)
            candidate.write_text(json.dumps({"schema": "x"}), encoding="utf-8")
            candidate.chmod(0o644)
            with self.assertRaisesRegex(SystemExit, "invalid owner, mode"):
                load_candidate_json(candidate, 1024, owner_only=True)
            candidate.chmod(0o600)
            alias = root / "alias.json"
            os.symlink(candidate, alias)
            with self.assertRaisesRegex(SystemExit, "unavailable or invalid"):
                load_candidate_json(alias, 1024, owner_only=True)

    def test_owner_only_generation_rows_preserve_exact_encrypted_bytes(self) -> None:
        row = self.generation_row()
        path = "community/ko/rcommunity/2026/09/00000000-0000-0000-0000-000000000001.json"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            root.chmod(0o700)
            source = root / "generation.jsonl"
            source.write_bytes(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode() + b"\n")
            source.chmod(0o600)
            loaded = load_generation_rows_file(source)
            self.assertEqual(loaded, [row])

            def encrypted_bytes(candidate: dict[str, object]) -> bytes:
                item = generation_community_item(candidate, "ko")
                item["path"] = path
                proof = community_generation_proof("2026-09-20 14:20:30.123456", {item["uuid"]: item}, [candidate])
                document = encrypt_document(
                    {"schema": "web-r.community.content.plain.v1", "item": item},
                    b"x" * 32, path, "ko", str(item["uuid"]),
                )
                return json.dumps({"proof": proof, "document": document}, ensure_ascii=False, separators=(",", ":")).encode()

            self.assertEqual(encrypted_bytes(loaded[0]), encrypted_bytes(row))

            source.write_bytes(json.dumps({**row, "email": "private@example.test"}).encode() + b"\n")
            with self.assertRaisesRegex(SystemExit, "private fields"):
                load_generation_rows_file(source)

            source.write_bytes(json.dumps(row).encode() + b"\n")
            source.chmod(0o644)
            with self.assertRaisesRegex(SystemExit, "owner-only"):
                load_generation_rows_file(source)
            source.chmod(0o600)
            source.write_bytes(json.dumps(row).encode())
            with self.assertRaisesRegex(SystemExit, "incomplete"):
                load_generation_rows_file(source)
            alias = root / "alias.jsonl"
            os.symlink(source, alias)
            with self.assertRaisesRegex(SystemExit, "unavailable or invalid"):
                load_generation_rows_file(alias)

    def test_workshop_export_proof_is_complete_and_order_independent(self) -> None:
        items = {
            "workshop-b": {"uuid": "workshop-b", "title": "B", "board_key": "board"},
            "workshop-a": {"uuid": "workshop-a", "title": "A", "board_key": "board"},
        }
        first = {
            "board": [{"uuid": "post-b"}, {"uuid": "post-a"}],
            "unreferenced": [{"uuid": "must-not-affect-proof"}],
        }
        second = {"board": list(reversed(first["board"]))}

        proof = workshop_export_proof(items, first)

        self.assertTrue(proof["complete"])
        self.assertEqual(proof["item_count"], 2)
        self.assertEqual(proof["post_count"], 2)
        self.assertEqual(proof["content_hash"], proof["catalog_token"])
        self.assertEqual(proof, workshop_export_proof(items, second))

    def test_workshop_export_proof_rejects_empty_items_or_posts(self) -> None:
        with self.assertRaisesRegex(SystemExit, "workshop export is empty"):
            workshop_export_proof({}, {"board": [{"uuid": "post"}]})
        with self.assertRaisesRegex(SystemExit, "no source posts"):
            workshop_export_proof(
                {"workshop": {"uuid": "workshop", "board_key": "board"}}, {}
            )

    @staticmethod
    def generation_row() -> dict[str, object]:
        return {
            "uuid": "00000000-0000-0000-0000-000000000001",
            "source": "rcommunity",
            "category": "R Community",
            "category_url": "rcommunity",
            "category_url_sub": "",
            "source_type": "rss",
            "source_id": "source",
            "source_name": "name",
            "platform": "R",
            "title": "<테스트>&\u2028",
            "content": "내용",
            "user_uuid": "u",
            "user_nickname": "R Community",
            "user_role": "Bot",
            "url": "/community/read/x/",
            "deduped_item_count": 3,
            "published_at": "2026-09-20 14:20:30",
            "updated_at": "",
            "withdrawal_revision": 700,
            "account_authority_revision": 701,
            "category_authority_revision": 702,
        }


if __name__ == "__main__":
    unittest.main()
