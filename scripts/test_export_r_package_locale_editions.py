from __future__ import annotations

from contextlib import redirect_stdout
import hashlib
import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from export_r_ecosystem_cdn import CONTENT_SCHEMA, derive_key, encrypt_document, write_json_atomic
from export_r_package_cdn import PACKAGE_MANIFEST_SCHEMA, main
from export_r_package_locale_editions import (
    SELECTION_SCHEMA, export_approved_editions, retain_approved_package_editions, selected_source_digest,
)
from r_ecosystem_locales import SUPPORTED_LANGUAGES
from validate_r_package_registry_v2 import load_encrypted_document


class PackageLocaleEditionsTests(unittest.TestCase):
    def git(self, *args):
        return subprocess.check_output(
            ["git", "-C", str(self.repository), *args], text=True, stderr=subprocess.DEVNULL,
        ).strip()

    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.repository = self.root / "origin"
        self.repository.mkdir()
        self.git("init", "-q")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        self.key = derive_key("test-only-package-locale-key")
        self.path = "packages/ko/details/alpha.json"
        self.item = {
            "key": "cran|alpha", "repository": "CRAN", "package_name": "alpha",
            "latest_version": "4.0.5", "published_at": "2026-12-03 12:00:00",
            "title": "원본 제목", "description": "원본 설명", "path": self.path, "downloads_30d": 101,
        }
        self.write_source()
        self.commit = self.git("rev-parse", "HEAD")
        self.selection = {
            "schema": SELECTION_SCHEMA, "base_commit": self.commit, "language": "zh-Hans",
            "packages": {"cran|alpha": {
                "source_sha256": selected_source_digest(self.item),
                "title": "绘图工具", "description": "使用图形语法把数据映射为图形。",
            }},
        }
        self.review = self.root / "review.json"
        self.env = self.root / "fixture.env"
        self.env.write_text("R_ECOSYSTEM_CONTENT_KEY=test-only-package-locale-key\n", encoding="utf-8")
        self.destination = self.root / "prepared"

    def write_source(self, *other_packages):
        manifest_path = "packages/ko/index.json"
        manifest = {"schema": PACKAGE_MANIFEST_SCHEMA, "language": "ko", "generated_at": "2026-12-21T00:00:00Z",
                    "packages": {item["key"]: item for item in (self.item, *other_packages)}}
        profile = {key: self.item[key] for key in ("repository", "package_name", "latest_version", "title", "description")}
        detail = {"schema": CONTENT_SCHEMA, "kind": "package_detail", "detail": {
            "profile": profile, "source_profiles": [profile],
            "versions": [{"package_version": "4.0.5"}], "dependencies": [{"name": "R"}],
        }}
        for name, body in ((manifest_path, manifest), (self.path, detail)):
            write_json_atomic(self.repository / name, encrypt_document(body, self.key, name, "ko", "", compress=True))
        self.git("add", "--", "packages")
        self.git("commit", "-qm", "Write fixture source")

    def write_selection(self):
        self.review.write_text(json.dumps(self.selection, ensure_ascii=False), encoding="utf-8")
        return hashlib.sha256(self.review.read_bytes()).hexdigest()

    def expose(self, commit, digest, *, dry_run):
        return export_approved_editions(
            self.repository, commit, self.review, digest, "zh-Hans", self.destination, self.key, dry_run=dry_run,
        )

    def test_export_command_keeps_lifecycle_data_and_writes_matching_locale_list_and_detail(self):
        digest = self.write_selection()
        args = ["export_r_package_cdn.py", "--language", "zh-Hans", "--env", str(self.env),
                "--cdn-root", str(self.destination), "--base-package-cdn", str(self.repository),
                "--base-package-commit", self.commit, "--approved-package-editions", str(self.review),
                "--approved-package-editions-sha256", digest]
        outputs = []
        for dry in (True, False):
            with patch("sys.argv", args + (["--dry-run"] if dry else [])), redirect_stdout(io.StringIO()) as stdout:
                self.assertEqual(main(), 0)
            outputs.append(json.loads(stdout.getvalue()))
            self.assertEqual(self.destination.exists(), not dry)
        self.assertEqual(outputs[0]["documents"], outputs[1]["documents"])
        for filename, expected_sha in outputs[1]["documents"].items():
            self.assertEqual(hashlib.sha256((self.destination / filename).read_bytes()).hexdigest(), expected_sha)
        manifest, _ = load_encrypted_document(self.destination, "packages/zh-hans/index.json", self.key)
        entry = manifest["packages"]["cran|alpha"]
        localized, encoded = load_encrypted_document(self.destination, entry["path"], self.key)
        self.assertEqual(manifest["language"], "zh-hans")
        self.assertEqual(localized["detail"]["profile"]["title"], entry["title"])
        self.assertEqual(localized["detail"]["profile"]["description"], entry["description"])
        self.assertEqual(localized["detail"]["source_profiles"][0]["title"], "绘图工具")
        self.assertEqual(localized["detail"]["dependencies"], [{"name": "R"}])
        self.assertEqual(entry["published_at"], self.item["published_at"])
        self.assertEqual(entry["downloads_30d"], 101)
        with self.assertRaises(FileExistsError):
            self.expose(self.commit, digest, dry_run=False)
        self.assertEqual((self.destination / entry["path"]).read_bytes(), encoded)

    def test_unrelated_update_reuses_approved_text_but_source_changes_fail(self):
        digest = self.write_selection()
        self.item["downloads_30d"] = 102
        self.write_source()
        new_commit = self.git("rev-parse", "HEAD")
        proof = self.expose(new_commit, digest, dry_run=True)
        self.assertEqual(proof["review_commit"], self.commit)
        self.assertEqual(proof["base_commit"], new_commit)
        self.item["description"] = "새 설명"
        self.write_source()
        with self.assertRaisesRegex(ValueError, "reviewed version and source text"):
            self.expose(self.git("rev-parse", "HEAD"), digest, dry_run=False)
        self.assertFalse(self.destination.exists())

    def test_regular_export_retains_complete_cluster_only_for_reviewed_source(self):
        selection_sha = self.write_selection()
        current = dict(self.item)
        self.item.update(title="검토한 제목", description="검토한 설명", published_locales=list(SUPPORTED_LANGUAGES),
                         published_source_sha256=selected_source_digest(current))
        self.write_source()
        base = "https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_packages@" + self.git("rev-parse", "HEAD")
        prepared = self.expose(self.git("rev-parse", "HEAD"), selection_sha, dry_run=False)
        localized, _ = load_encrypted_document(self.destination, "packages/zh-hans/index.json", self.key)
        self.assertEqual(prepared["translated_packages"], 1)
        self.assertNotIn("published_locales", localized["packages"]["cran|alpha"])
        for version, expected in (("4.0.5", 1), ("4.0.6", 0)):
            with self.subTest(version=version):
                package = {**current, "latest_version": version, "downloads_30d": 223}
                profile = dict(package)
                self.assertEqual(retain_approved_package_editions(
                    self.repository, base, {"cran|alpha": package}, {"alpha": {"source_profiles": [profile]}}, self.key,
                ), expected)
                self.assertEqual(package.get("published_locales"), list(SUPPORTED_LANGUAGES) if expected else None)
                self.assertEqual(profile["title"], self.item["title"] if expected else current["title"])
                self.assertEqual(package["downloads_30d"], 223)

    def test_update_retains_other_published_editions_from_the_same_canonical_generation(self):
        beta = {**self.item, "key": "cran|beta", "package_name": "beta", "path": "packages/ko/details/beta.json"}
        self.write_source(beta)
        locale_path = "packages/zh-hans/index.json"
        beta_path = "packages/zh-hans/details/beta.json"
        kept = {**beta, "path": beta_path, "title": "保留标题", "description": "保留描述"}
        retired = {**kept, "key": "cran|gamma", "package_name": "gamma"}
        previous = {"schema": PACKAGE_MANIFEST_SCHEMA, "language": "zh-hans",
                    "packages": {"cran|beta": kept, "cran|gamma": retired}, "news": {"existing": {"title": "保留新闻"}}}
        write_json_atomic(self.repository / locale_path,
                          encrypt_document(previous, self.key, locale_path, "zh-hans", "", compress=True))
        self.git("add", "--", locale_path)
        self.git("commit", "-qm", "Retain existing locale")
        report = self.expose(self.git("rev-parse", "HEAD"), self.write_selection(), dry_run=False)
        merged, _ = load_encrypted_document(self.destination, locale_path, self.key)
        self.assertEqual(report["retained_packages"], 1)
        self.assertEqual(set(merged["packages"]), {"cran|alpha", "cran|beta"})
        self.assertEqual(merged["packages"]["cran|beta"], kept)
        self.assertEqual(merged["news"], previous["news"])
        self.assertNotIn(beta_path, report["documents"])

    def test_unapproved_edits_and_missing_canonical_key_leave_no_output(self):
        digest = self.write_selection()
        self.review.write_text("{}", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "selection digest mismatch"):
            self.expose(self.commit, digest, dry_run=False)
        self.selection["packages"]["cran|ghost"] = self.selection["packages"].pop("cran|alpha")
        with self.assertRaisesRegex(ValueError, "no approved canonical item"):
            self.expose(self.commit, self.write_selection(), dry_run=False)
        self.assertFalse(self.destination.exists())
