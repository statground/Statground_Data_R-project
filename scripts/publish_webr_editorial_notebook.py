"""Register verified Web-R editorial Notebooks and reconcile public visibility."""

import argparse
from datetime import datetime
import fcntl
import hashlib
from io import BytesIO
import json
from pathlib import Path
import re
import subprocess
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from uuid import NAMESPACE_URL, uuid5
from xml.etree import ElementTree
from zipfile import ZipFile
from zoneinfo import ZoneInfo

from generate_webr_notebook_daily import (
    NOTEBOOK_BOT_UUID, clickhouse_json_each_row, insert_json_each_row, load_env,
)
from r_ecosystem_locales import SUPPORTED_LANGUAGES


SOURCE = "statground/web-r_contents"
BRANCH = "verified-notebook-publication"
READY = "publication/verified/notebooks/"
REQUESTS = "publication/testgo/notebooks/"
TABLE = "webr_webr.notebook"
MAX_BYTES = 8 << 20
ID = re.compile(r"\d{4}-\d{2}-\d{2}-[a-z0-9]+(?:-[a-z0-9]+)*")
SHA = re.compile("[a-f0-9]{40}")
FIELDS = ("data_markdown", "data_rcode", "data_rcode_result", "data_rpackage", "data_meta")
KST = ZoneInfo("Asia/Seoul")
PUBLIC_ORIGINS = ("https://www.web-r.org", "https://web-r.org")
PUBLIC_CANONICAL = PUBLIC_ORIGINS[0]
TESTGO = "https://testgo.web-r.org"
SITEMAP_NAMESPACE = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
XHTML_LINK = "{http://www.w3.org/1999/xhtml}link"
MAX_SITEMAP_BYTES = 50 << 20


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def bounded_entry(archive, name):
    entry = archive.getinfo(name)
    if entry.file_size > MAX_BYTES or archive.namelist().count(name) != 1:
        raise ValueError(f"invalid publication entry: {name}")
    return archive.read(entry)


def load_bundle(data, slug):
    if not ID.fullmatch(slug) or len(data) > MAX_BYTES:
        raise ValueError("invalid Notebook identity or oversized bundle")
    with ZipFile(BytesIO(data)) as bundle:
        prefix = slug + "/"
        request = json.loads(bounded_entry(bundle, prefix + "request.json"))
        compiled = json.loads(bounded_entry(bundle, prefix + "compiled.json"))
        prepared = json.loads(bounded_entry(bundle, prefix + "notebook-document.json"))
        preview_bytes = bounded_entry(bundle, prefix + "preview.zip")
    if (request["schema"] != "webr.testgo-notebook-request.v1" or request["id"] != slug
            or not SHA.fullmatch(request["commit"]) or any(
                type(request[k]) is not int or request[k] < 1 for k in ("pr", "run", "artifact"))):
        raise ValueError("missing immutable Notebook source provenance")
    return check_preview(request, compiled, prepared, preview_bytes)


def check_preview(request, compiled, prepared, preview_bytes):
    slug = request["id"]
    if not ID.fullmatch(slug) or len(preview_bytes) > MAX_BYTES:
        raise ValueError("invalid Notebook identity or oversized preview")
    date = datetime.fromisoformat(slug[:10]).date()
    prefix = slug + "/"
    if hashlib.sha256(preview_bytes).hexdigest() != request["archive_sha256"]:
        raise ValueError("Notebook preview ZIP does not match the approved request")
    with ZipFile(BytesIO(preview_bytes)) as preview:
        document = bounded_entry(preview, prefix + "notebook-document.json")
        if hashlib.sha256(document).hexdigest() != request["document_sha256"]:
            raise ValueError("Notebook document does not match the approved request")
        if json.loads(bounded_entry(preview, prefix + "input.json")) != compiled:
            raise ValueError("Notebook manuscript differs from the preview inputs")
        results = json.loads(bounded_entry(preview, prefix + "result.json"))["r_results"]
    original = json.loads(document)
    published = datetime.fromisoformat(request["published_at"])
    expected = {**original, "description": compiled["description"], "created_at": published.isoformat()}
    if (prepared != expected or original["schema"] != "webr.editorial-preview.v1"
            or original["id"] != slug or compiled["id"] != slug or original["title"] != compiled["title"]
            or published.tzinfo is None or published.astimezone(KST).date() != date
            or original["data_meta"]["version"] != "split-v1"):
        raise ValueError("Notebook reader document differs from its approved source")
    if original["data_meta"].get("editorial_locales") != compiled.get("locales"):
        raise ValueError("Notebook localized text differs from the compiled manuscript")
    for mode, key in (("markdown", "data_markdown"), ("r", "data_rcode")):
        expected_cells = [{"id": cell["id"], "source": cell["source"]}
                          for cell in compiled["cells"] if cell["mode"] == mode]
        if original[key] != expected_cells:
            raise ValueError(f"Notebook {mode} cells differ from the manuscript")
    expected_outputs = {r["id"]: r["output"] for r in results if r["id"] != 0}
    outputs = original["data_rcode_result"]
    if ({cell["id"]: cell["output"] for cell in outputs} != expected_outputs
            or len(outputs) != len(expected_outputs)
            or original["data_rpackage"] != compiled["required_packages"]):
        raise ValueError("Notebook execution output or package list changed")
    return request, prepared, published.astimezone(KST)


def native_row(request, document, published):
    slug = request["id"]
    identity = str(uuid5(NAMESPACE_URL, f"https://github.com/{SOURCE}/notebooks/{slug}"))
    timestamp = published.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    provenance = {"action": "publish_webr_editorial_notebook", "source_repo": SOURCE,
                  "editorial_id": slug, "source_commit": request["commit"],
                  "document_sha256": request["document_sha256"]}
    if request.get("schema") == "webr.owned-notebook-shadow.v1":
        provenance["owned_archive_sha256"] = request["archive_sha256"]
    else:
        provenance["artifact_id"] = request["artifact"]
    return {"uuid": identity, "uuid_share": identity, "uuid_user": NOTEBOOK_BOT_UUID,
            "active": 1, "share": 1, "title": document["title"], "description": document["description"],
            "created_at": timestamp, "updated_at": timestamp, "created_log": encode(provenance),
            "updated_log": encode(provenance), "favoriate": 0, "favoriate_at": None, "data_data": "[]",
            **{key: encode(document[key]) for key in FIELDS}}


def readback(env, row):
    identity = row["uuid"]
    existing = clickhouse_json_each_row(env, f"""
SELECT toString(uuid) AS uuid, toString(uuid_share) AS uuid_share, toString(uuid_user) AS uuid_user,
       active, share, title, description, data_markdown, data_rcode, data_rcode_result, data_rpackage, data_meta
  FROM {TABLE} AS n
 WHERE n.uuid = toUUID('{identity}') OR n.uuid_share = toUUID('{identity}')
 LIMIT 2
 FORMAT JSONEachRow
""")
    if not existing:
        return False
    if len(existing) != 1 or any(row[k] != value for k, value in existing[0].items()):
        raise ValueError("the stable Notebook identity has a conflicting or duplicate native record")
    return True


def register(env, row, apply):
    if readback(env, row):
        return "already_registered"
    if not apply:
        return "ready_to_register"
    require_testgo(row)
    result = insert_json_each_row(env, TABLE, row)
    if not readback(env, row):
        raise RuntimeError(f"Notebook writer returned without native readback ({result.get('reason', 'unknown')})")
    return "registered"


def public_response(url, fields=None, *, limit=MAX_BYTES):
    headers = {"Cache-Control": "no-cache", "X-Statground-Synthetic-Probe": "true"}
    if fields is not None:
        target = urlsplit(url)
        headers["Origin"] = f"{target.scheme}://{target.netloc}"
    request = Request(url, data=None if fields is None else urlencode(fields).encode(), headers=headers)
    with urlopen(request, timeout=12) as response:
        if response.status != 200 or response.geturl() != url:
            raise ValueError("unexpected public Notebook response")
        body = response.read(limit + 1)
    if len(body) > limit:
        raise ValueError("oversized public Notebook response")
    return body


def public_search_contains(origin, row, path, language=None):
    title = row["title"]
    fields = {"tag": "notebook", "page": 1, "search_scope": "title"}
    if language is not None:
        title = json.loads(row["data_meta"])["editorial_locales"]["variants"][language]["title"]
        fields["lang"] = language
    fields["txt_search"] = title
    result = json.loads(public_response(origin + "/blank/ajax_board/get_article_list/", fields))
    if (result.get("pending") or result.get("partial") or result.get("partial_sections")
            or result.get("ok") is False):
        return False
    entries = result["list"].values()
    matches = [entry for entry in entries if entry.get("url") == path]
    return len(matches) == 1 and matches[0].get("title") == title


def public_sitemap_contains(origin, path, languages=()):
    index = ElementTree.fromstring(public_response(origin + "/sitemap_notebook_index.xml"))
    links = [loc.text for loc in index.iter(SITEMAP_NAMESPACE + "loc")]
    # Only the registered canonical Notebook shards may be followed.
    canonical = (PUBLIC_CANONICAL, TESTGO) if origin == TESTGO else (PUBLIC_CANONICAL,)
    origins = "(?:" + "|".join(map(re.escape, canonical)) + ")"
    suffix = r"(?:_[0-9]+|_editorial)?" if origin == TESTGO else r"(?:_[0-9]+)?"
    shard_pattern = origins + rf"(/sitemap_notebook{suffix}\.xml)"
    shards = [match[1] for link in links if link and (match := re.fullmatch(shard_pattern, link))]
    if index.tag != SITEMAP_NAMESPACE + "sitemapindex" or not shards or len(shards) != len(set(shards)):
        return False
    found = set()
    canonical_host = None
    variants = {code: path if code == "ko" else path + "?" + urlencode({"lang": code}) for code in languages}
    expected_paths = set(variants.values()) if variants else {path}
    for shard in shards:
        xml = ElementTree.iterparse(BytesIO(public_response(origin + shard, limit=MAX_SITEMAP_BYTES)), events=("end",))
        for _, entry in xml:
            if entry.tag != SITEMAP_NAMESPACE + "url":
                continue
            location = urlsplit(entry.findtext(SITEMAP_NAMESPACE + "loc", ""))
            if location.path == path:
                host = f"{location.scheme}://{location.netloc}"
                relative = location.path + ("?" + location.query if location.query else "")
                if (host not in canonical or location.fragment or relative not in expected_paths
                        or relative in found or canonical_host is not None and host != canonical_host):
                    return False
                if variants:
                    links = [link.attrib for link in entry.findall(XHTML_LINK)]
                    expected = {**{code: host + rel for code, rel in variants.items()}, "x-default": host + path}
                    if (len(links) != len(expected) or any(link.get("rel") != "alternate" for link in links)
                            or {link.get("hreflang"): link.get("href") for link in links} != expected):
                        return False
                found.add(relative)
                canonical_host = host
            entry.clear()
        if xml.root.tag != SITEMAP_NAMESPACE + "urlset":
            return False
    return found == expected_paths


def notebook_reader_matches(origin, row, language=None):
    fields = {"notebook_id": row["uuid_share"]}
    expected = {"title": row["title"], "description": row["description"],
                **{key: json.loads(row[key]) for key in FIELDS}}
    if language is None:
        fields["source_only"] = "true"
    else:
        fields["lang"] = language
        metadata = expected["data_meta"]
        variant = metadata.pop("editorial_locales")["variants"][language]
        expected.update(title=variant["title"], description=variant["description"], data_markdown=variant["markdown"])
        metadata.update(editorial_locale=language, editorial_chart_alt=variant["chart_alt"])
    response = json.loads(public_response(origin + "/webr/ajax_get_notebook_data/", fields))
    return (response.get("ok") is True and response.get("can_edit") is False
            and all(response["item"].get(key) == value for key, value in expected.items()))


def localized_notebook_reader_matches(origin, row):
    locales = json.loads(row["data_meta"]).get("editorial_locales")
    if locales is None:
        return True
    return (set(locales["variants"]) == set(SUPPORTED_LANGUAGES)
            and all(notebook_reader_matches(origin, row, code) for code in SUPPORTED_LANGUAGES))


def notebook_sitemap_languages(row):
    return SUPPORTED_LANGUAGES if "editorial_locales" in json.loads(row["data_meta"]) else ()


def notebook_title_search_matches(origin, row, path):
    languages = notebook_sitemap_languages(row)
    if not languages:
        return public_search_contains(origin, row, path)
    return all(public_search_contains(origin, row, path, code) for code in languages)


def require_testgo(row):
    path = f"/webr/notebook/view/{row['uuid_share']}/"
    checks = (
        ("detail", lambda: bool(public_response(TESTGO + path))),
        ("reader_output", lambda: notebook_reader_matches(TESTGO, row)),
        ("title_search", lambda: notebook_title_search_matches(TESTGO, row, path)),
        ("sitemap", lambda: public_sitemap_contains(TESTGO, path, notebook_sitemap_languages(row))),
        ("localized_reader_output", lambda: localized_notebook_reader_matches(TESTGO, row)),
    )
    for name, verify in checks:
        try:
            passed = verify()
        except (OSError, ValueError, KeyError, TypeError, AttributeError, ElementTree.ParseError):
            passed = False
        if not passed:
            raise ValueError(f"testgo Notebook verification failed before registration: {name}")


def public_visibility(row):
    path = f"/webr/notebook/view/{row['uuid_share']}/"
    status = {}
    for origin in PUBLIC_ORIGINS:
        checks = {}
        for name, verify in (
            ("detail", lambda: (bool(public_response(origin + path)) and notebook_reader_matches(origin, row)
                                and localized_notebook_reader_matches(origin, row))),
            ("search", lambda: notebook_title_search_matches(origin, row, path)),
            ("sitemap", lambda: public_sitemap_contains(origin, path, notebook_sitemap_languages(row))),
        ):
            try:
                checks[name] = verify()
            except (OSError, ValueError, KeyError, AttributeError, ElementTree.ParseError):
                checks[name] = False
        status[origin] = checks
    return status


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args], timeout=60)


def reconcile(repo, state, env, apply):
    if git(repo, "remote", "get-url", "origin").decode().strip() != f"git@github.com:{SOURCE}.git":
        raise ValueError("the queue reader requires the registered private editorial repository")
    ref = f"refs/remotes/origin/{BRANCH}"
    main = "refs/remotes/origin/main"
    git(repo, "fetch", "-q", "--no-tags", "origin", f"refs/heads/{BRANCH}:{ref}", f"refs/heads/main:{main}")
    feed = git(repo, "rev-parse", ref).decode().strip()
    head = git(repo, "rev-parse", main).decode().strip()
    entries = git(repo, "ls-tree", "-rz", feed, "--", READY).decode().split("\0")
    failed = []
    for entry in filter(None, entries):
        info, filename = entry.split("\t", 1)
        slug = filename.removeprefix(READY).removesuffix(".zip")
        mode, kind, blob = info.split()
        if mode != "100644" or kind != "blob" or filename != READY + slug + ".zip" or not ID.fullmatch(slug):
            raise ValueError("unexpected file in the verified Notebook queue")
        receipt = state / (slug + ".json")
        previous = json.loads(receipt.read_bytes()) if receipt.is_file() else {}
        if previous.get("blob") == blob and previous.get("status") == "published":
            continue
        try:
            if int(git(repo, "cat-file", "-s", blob)) > MAX_BYTES:
                raise ValueError("oversized Notebook queue item")
            request, document, published = load_bundle(git(repo, "cat-file", "blob", blob), slug)
            active = git(repo, "ls-tree", "--name-only", head, "--", REQUESTS + slug + ".json")
            if not active:
                continue
            if request != json.loads(git(repo, "show", f"{head}:{REQUESTS}{slug}.json")):
                raise ValueError("verified input differs from the current publication request")
            row = native_row(request, document, published)
            native_status = register(env, row, apply)
            result = {"status": native_status, "id": slug, "uuid": row["uuid"], "blob": blob}
            if native_status != "ready_to_register":
                visibility = public_visibility(row)
                complete = all(all(checks.values()) for checks in visibility.values())
                result.update(status="published" if complete else "pending_public_visibility",
                              native_status=native_status, public_visibility=visibility)
            print(encode(result), flush=True)
            if apply:
                temp = receipt.with_suffix(".tmp")
                temp.write_text(encode(result) + "\n", encoding="utf-8")
                temp.replace(receipt)
        except (OSError, ValueError, KeyError, RuntimeError, SystemExit, subprocess.SubprocessError) as exc:
            print(encode({"status": "failed", "id": slug, "error": str(exc)}), flush=True)
            failed.append(slug)
    if failed:
        raise ValueError(f"{len(failed)} verified Notebook request(s) require retry")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--bundle", type=Path)
    source.add_argument("--source-repository", type=Path)
    parser.add_argument("--id")
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if bool(args.bundle) != bool(args.id):
        parser.error("--id is required with --bundle")
    if args.apply and args.bundle:
        parser.error("publication requires the verified Notebook queue")
    try:
        with args.lock.open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            env = load_env(args.env_file)
            if args.source_repository:
                reconcile(args.source_repository, args.lock.parent, env, args.apply)
                return
            with args.bundle.open("rb") as bundle:
                row = native_row(*load_bundle(bundle.read(MAX_BYTES + 1), args.id))
            print(encode({"status": register(env, row, args.apply),
                          "id": args.id, "uuid": row["uuid"]}), flush=True)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
