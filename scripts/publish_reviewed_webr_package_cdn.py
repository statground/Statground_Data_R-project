#!/usr/bin/env python3
"""Activate the reviewed ggplot2 CDN edition using the package release owner."""
from __future__ import annotations

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from verify_web_r_cdn_release import clickhouse_json_each_row

REPO = "statground/web-r_CDN2_packages"
SCOPE = "web-r-packages"
LANGUAGE = "ko"
PARENT = "285ebb33a2ab947eae26670b7ae7d9f1f1386c20"
CANDIDATE = "4c461671ca270f442a9248834cfbaee5380571ac"
CDN = f"https://cdn.jsdelivr.net/gh/{REPO}@"
API = f"https://api.github.com/repos/{REPO}/git"
OWNER_REPOSITORY = "statground/Statground_Data_R-project"
MANIFESTS = ("packages/ko/index.json", "packages/ko/versions.json", "packages/ko/v2/registry.json")
ANCHORS = {
    MANIFESTS[0]: (1621700, "1d459faf09996b53a9de5316e4a2b14877dad6851686546e79e568379f40a54f"),
    MANIFESTS[2]: (5496, "37b8cc5d692ae19019611c9db8caf857753d8f685d8751b1e69d987824ea2790"),
}


def github_main(token: str, activate: bool = False) -> str:
    api_ref = "refs" if activate else "ref"
    request = Request(
        f"{API}/{api_ref}/heads/main", method="PATCH" if activate else "GET",
        data=json.dumps({"sha": CANDIDATE, "force": False}).encode() if activate else None,
        headers={
            "Accept": "application/vnd.github+json", "Authorization": "Bearer " + token,
            "Content-Type": "application/json", "User-Agent": "Web-R package CDN owner",
        },
    )
    try:
        with urlopen(request, timeout=12) as response:
            return str(json.load(response)["object"]["sha"])
    except HTTPError as error:
        raise RuntimeError(f"package repository ref returned HTTP {error.code}") from None


def current_release() -> dict:
    rows = clickhouse_json_each_row(
        """
        SELECT release_id, cdn_repo, cdn_branch, commit_sha, base_url, item_count
          FROM Data_R_Community_Service.v_web_r_cdn_release_latest
         WHERE release_scope = {scope:String} AND language = {language:String} AND active = 1
         LIMIT 1 FORMAT JSONEachRow
        """,
        {"scope": SCOPE, "language": LANGUAGE},
    )
    if len(rows) != 1:
        raise RuntimeError("package release pointer is unavailable")
    row = rows[0]
    commit = row["commit_sha"]
    if (commit not in (PARENT, CANDIDATE) or row["cdn_repo"] != REPO or row["cdn_branch"] != "main"
            or row["base_url"] != CDN + commit or row["release_id"] != f"{SCOPE}:{LANGUAGE}:{commit}"
            or int(row["item_count"]) <= 0):
        raise RuntimeError("package parent or previous inventory changed")
    return row


def verify_anchors() -> None:
    for path, (size, digest) in ANCHORS.items():
        request = Request(CDN + CANDIDATE + "/" + path, headers={"User-Agent": "Web-R package CDN owner"})
        with urlopen(request, timeout=12) as response:
            body = response.read(size + 1)
            if (response.status != 200 or response.headers.get_content_type() != "application/json"
                    or len(body) != size or sha256(body).hexdigest() != digest):
                raise RuntimeError(f"package CDN anchor differs at {path}")


def record_release(count: int) -> bool:
    with TemporaryDirectory(prefix="webr-package-owner-") as temp:
        report = Path(temp) / "release.json"
        report.write_text(json.dumps({
            "schema": "web-r.content-cdn.export-report.v2", "scope": SCOPE, "language": LANGUAGE,
            "item_count": count, "manifest_paths": MANIFESTS, "reviewed_package": "cran|ggplot2",
            "reviewed_editions": 23, "test_source": "fd2a3f8bc30684e00712f5b0e3b1aee0b326227c",
            "test_receipt": "a5c230f1fa00856e6fceb6538c259cac68645f274a032032abfa3305e2400594",
            "production_source": "e31a945e2a64f7212465f7ae74fee41a3819799e",
        }) + "\n", encoding="utf-8")
        command = [
            sys.executable, str(Path(__file__).with_name("record_web_r_cdn_release.py")),
            "--report", str(report), "--commit-sha", CANDIDATE, "--repo", REPO, "--branch", "main",
            "--scope", SCOPE, "--language", LANGUAGE,
        ]
        completed = subprocess.run(
            command, check=False, capture_output=True, timeout=65,
            env={**os.environ, "WEB_R_CDN_RELEASE_RECORD_TRANSIENT_FAIL_OPEN": "false",
                 "WEB_R_CDN_RELEASE_RECORD_ATTEMPTS": "1"},
        )
        return completed.returncode == 0


def publish(token: str, apply: bool) -> str:
    main = github_main(token)
    release = current_release()
    expected = release["commit_sha"]
    if main not in (PARENT, CANDIDATE) or expected == CANDIDATE and main != CANDIDATE:
        raise RuntimeError("package repository main and release pointer differ")
    verify_anchors()
    if expected == CANDIDATE:
        return "already_active"
    if not apply:
        return "checked"
    if main == PARENT and github_main(token, activate=True) != CANDIDATE:
        raise RuntimeError("package CDN ref did not advance")
    if github_main(token) != CANDIDATE:
        raise RuntimeError("package CDN ref changed before release")
    before_write = current_release()
    if before_write["commit_sha"] == CANDIDATE:
        return "already_active"
    if before_write != release:
        raise RuntimeError("package release inventory changed before recording")
    try:
        acknowledged = record_release(int(release["item_count"]))
    except subprocess.TimeoutExpired:
        acknowledged = False
    for delay in (0, 2, 5, 10):
        if delay:
            time.sleep(delay)
        if current_release()["commit_sha"] == CANDIDATE:
            return "published"
    raise RuntimeError("package release record did not become visible" if acknowledged
                       else "package release write outcome remains unverified")


def main() -> int:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--apply", action="store_true")
    flags = cli.parse_args()
    if (os.environ.get("GITHUB_REPOSITORY") != OWNER_REPOSITORY or os.environ.get("GITHUB_EVENT_NAME") != "push"
            or os.environ.get("GITHUB_REF") != "refs/heads/main" or os.environ.get("GITHUB_RUN_ATTEMPT") != "1"):
        cli.error("run the scoped release from a new owner default-branch push")
    token = os.environ.get("STATGROUND_CDN2_ADMIN_TOKEN", "")
    if not token:
        cli.error("package CDN owner credential is unavailable")
    try:
        state = publish(token, flags.apply)
    except (RuntimeError, URLError, TimeoutError) as error:
        print(json.dumps({"status": "blocked", "reason": str(error)}))
        return 1
    print(json.dumps({"status": state, "package_commit": CANDIDATE, "approved_editions": 23}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
