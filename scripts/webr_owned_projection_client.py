"""Continue a verified Notebook through the native public generation on the owner servers."""

import argparse
import base64
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from urllib.request import urlopen

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from webr_owned_projection_protocol import (COMMUNITY_EXPORT_FILES, GENERATION, HASH, MAX_HANDOFF, MAX_PUBLIC_BYTES,
                                            NOTEBOOK_FIELDS, canonical, read_bounded, save, sha, sign_community_cdn, signed)

REMOTE = ("ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes", "-oClearAllForwardings=yes",
          "-oConnectTimeout=7", "lv999@192.168.0.15", "/usr/local/bin/webr-owned-notebook-projection")
COMMUNITY_REMOTE = (*REMOTE[:-1], "/usr/local/bin/webr-owned-community")
CDN_REPO = "git@github.com:statground/web-r_CDN2_community.git"
FILES = COMMUNITY_EXPORT_FILES


class Pending(RuntimeError):
    pass


def run(argv, phase, *, data=None, timeout=45, env=None):
    result = subprocess.run(argv, input=data, capture_output=True, check=False, timeout=timeout, env=env)
    if result.returncode:
        raise Pending(phase)
    return result.stdout


def remote(action, job_id=None, data=None):
    remote_command = COMMUNITY_REMOTE if action.startswith("community-") else REMOTE
    args = (*remote_command, action) if job_id is None else (*remote_command, action, job_id)
    raw = run(args, "owner_exchange_" + action, data=data, timeout=45)
    if len(raw) > (64 << 20 if action in {"export", "community-export"} else MAX_HANDOFF):
        raise ValueError("projection exchange response size differs")
    return json.loads(raw)


def git(repo, *args, timeout=70):
    return run(("git", "-C", str(repo), *args), "git_" + next(x for x in args if not x.startswith("-")),
               timeout=timeout).decode().strip()


def load_module(name, path):
    sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def pending_notebook(repo, state, publisher):
    if git(repo, "remote", "get-url", "origin") != f"git@github.com:{publisher.SOURCE}.git":
        raise ValueError("verified Notebook queue repository differs")
    for entry in sorted(state.glob("????-??-??-*.json")):
        current = json.loads(read_bounded(entry, MAX_HANDOFF))
        if current.get("status") != "pending_public_visibility" or current.get("native_status") not in {
            "registered", "already_registered",
        }:
            continue
        blob = current["blob"]
        if not publisher.SHA.fullmatch(blob) or int(publisher.git(repo, "cat-file", "-s", blob)) > publisher.MAX_BYTES:
            raise ValueError("invalid verified Notebook bundle identity")
        source, record, published = publisher.load_bundle(publisher.git(repo, "cat-file", "blob", blob), current["id"])
        if source.get("schema") != publisher.OWNED_SCHEMA:
            continue
        is_locale_revision = source.get("operation") == "locale_backfill"
        active = (publisher.owned_request_path(source) if is_locale_revision
                  else publisher.OWNED_REQUESTS + current["id"] + ".json")
        if json.loads(publisher.git(repo, "show", f"refs/remotes/origin/main:{active}")) != source:
            raise ValueError("Notebook projection is no longer approved")
        row = publisher.native_row(source, record, published)
        if row["uuid_share"] != current["uuid"]:
            raise ValueError("Notebook projection identity differs")
        rendered = {field: record[field] for field in NOTEBOOK_FIELDS}
        article = {"job_id": source["job_id"], "slug": source["id"], "uuid": row["uuid_share"],
                   "commit": source["commit"], "artifact_sha256": source["archive_sha256"],
                   "manifest_sha256": source["manifest_sha256"], "document_sha256": source["document_sha256"],
                   "rendered_sha256": sha(canonical(rendered)), "published_at": source["published_at"]}
        status = remote("status", article["job_id"])
        if status["job_id"] != article["job_id"] or (status["state"] != "unknown"
                and status["article_sha256"] != sha(canonical(article))):
            raise ValueError("Notebook projection status identity differs")
        if status["state"] == "released":
            # The visibility reconciler owns readback for released jobs. A slow or
            # incomplete public readback must not queue their data again.
            continue
        if status["state"] == "unknown":
            path = f"/webr/notebook/view/{article['uuid']}/"
            languages = publisher.notebook_sitemap_languages(row) if is_locale_revision else ()
            if is_locale_revision and not languages:
                raise ValueError("Notebook locale projection has no verified languages")
            if all((not languages or publisher.public_sitemap_contains(origin, path, languages))
                   and publisher.public_search_contains(origin, row, path, "ko")
                   and publisher.notebook_reader_matches(origin, row)
                   for origin in publisher.PUBLIC_ORIGINS):
                continue
            if is_locale_revision:
                # The signed proof already binds the full locale readback to these bytes.
                if not publisher.notebook_reader_matches(publisher.TESTGO, row):
                    raise ValueError("TEST Notebook locale source changed after the signed readback")
            else:
                publisher.require_testgo(row)
        return article, status
    return None


def verify_locale_parent(locale_parent, scripts, expected_generation, expected_cdn):
    if locale_parent is None:
        raise Pending("qualified_locale_parent_required")
    authority = json.loads(read_bounded(locale_parent, MAX_HANDOFF, os.geteuid()))
    expected_base = "https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@" + expected_cdn
    if authority["generation"] != expected_generation or authority["cdn_base_url"] != expected_base:
        raise Pending("locale_parent_differs_from_candidate_parent")
    parent_verifier = load_module("projection_locale_parent", scripts / "webr_community_publication_fallback.py")
    exporter = load_module("projection_cdn_export", scripts / "export_community_cdn.py")
    try:
        parent_verifier.require_live_locale_parent(sha(exporter.go_canonical_json_bytes(authority)))
    except parent_verifier.FallbackError:
        raise Pending("locale_parent_differs_across_public_readers") from None


def verify_workshop_editions_preserved(tree, predecessor, scripts, key):
    path = "community/ko/workshop/index.json"
    verifier = load_module("projection_workshop_cdn_readback", scripts / "verify_community_generation_cdn.py")
    previous = run(("git", "-C", str(tree), "show", f"{predecessor}:{path}"), "workshop_editions_parent")
    candidate = read_bounded(tree / path, MAX_PUBLIC_BYTES)
    before = verifier.decrypt_workshop(previous, key, path)["items"]
    after = verifier.decrypt_workshop(candidate, key, path)["items"]
    if not isinstance(before, dict) or not before or not isinstance(after, dict) or not after:
        raise ValueError("Workshop edition catalogue is incomplete")
    before_editions = {identity: row["editions"] for identity, row in before.items() if "editions" in row}
    after_editions = {identity: row["editions"] for identity, row in after.items() if "editions" in row}
    if before_editions != after_editions:
        raise Pending("existing_workshop_editions_would_change")


def export_candidate(article, status, store, cdn, scripts, env_file, locale_parent):
    note = f"community/ko/notebook/{article['slug'][:4]}/{article['slug'][5:7]}/{article['uuid']}.json"

    def fetch():
        bundle = remote("export", article["job_id"])
        return {name: base64.b64decode(raw, validate=True) for name, raw in bundle.items()}

    return export_generation(status, store, cdn, scripts, env_file, locale_parent, fetch,
                             notebook=(article["uuid"], note))


def export_scheduled_candidate(transfer, files, stage_job_id, store, cdn, scripts, env_file, locale_parent):
    from export_community_cdn import go_canonical_json_bytes

    if (transfer["stage_job_id"] != stage_job_id or not HASH.fullmatch(stage_job_id)
            or not HASH.fullmatch(transfer["stage_receipt_sha256"]) or not GENERATION.fullmatch(transfer["generation"])):
        raise ValueError("regular Community transfer identity differs")
    authority = json.loads(read_bounded(locale_parent, MAX_HANDOFF, os.geteuid()))
    if sha(go_canonical_json_bytes(authority)) != transfer["parent_sha256"]:
        raise ValueError("regular Community parent differs")
    if (set(files) != set(FILES) or set(transfer["file_sha256"]) != set(FILES)
            or any(not 0 < len(files[name]) <= maximum or sha(files[name]) != transfer["file_sha256"][name]
                   for name, maximum in zip(FILES, (MAX_HANDOFF, 16 << 20, MAX_PUBLIC_BYTES), strict=True))):
        raise ValueError("regular Community staged bytes differ")
    status = {"generation": transfer["generation"], "loader_receipt_sha256": transfer["file_sha256"][FILES[0]]}
    binding = {"stage_job_id": stage_job_id, "stage_receipt_sha256": transfer["stage_receipt_sha256"]}
    return export_generation(status, store, cdn, scripts, env_file, locale_parent, lambda: files,
                             stage_binding=binding)


def export_generation(status, store, cdn, scripts, env_file, locale_parent, fetch, *, notebook=None, stage_binding=None):
    generation = status["generation"]
    note = notebook[1] if notebook is not None else None
    transfer = store / "cdn-transfer.json"
    tree = store / "cdn"
    if git(cdn, "remote", "get-url", "origin") != CDN_REPO:
        raise ValueError("Community CDN Git origin differs")
    parent = git(cdn, "ls-remote", "origin", "refs/heads/main").split()[0]
    if transfer.exists():
        checkpoint = json.loads(read_bounded(transfer, MAX_HANDOFF))
        if checkpoint["generation"] != generation or checkpoint.get("stage_binding") != stage_binding:
            raise ValueError("local CDN handoff generation differs")
        commit = checkpoint["cdn_commit"]
        if git(tree, "rev-parse", "HEAD") != commit:
            raise ValueError("local CDN handoff source differs")
        if parent != commit and parent != checkpoint["parent"]:
            local = subprocess.run(["git", "-C", str(cdn), "merge-base", "--is-ancestor", commit, parent],
                                   capture_output=True, timeout=12)
            if local.returncode:
                raise Pending("cdn_remote_changed_after_checkpoint")
    else:
        intent = store / "cdn-intent.json"
        if not intent.is_file():
            reservation = {"parent": parent, "generation": generation}
            if stage_binding is not None:
                reservation["stage_binding"] = stage_binding
            save(intent, canonical(reservation))
        expected = json.loads(read_bounded(intent, MAX_HANDOFF))
        if expected["generation"] != generation or expected.get("stage_binding") != stage_binding:
            raise ValueError("local CDN export reservation differs")
        bundle = fetch()
        if set(bundle) != set(FILES):
            raise ValueError("Community candidate payload set differs")
        for name in FILES:
            raw = bundle[name]
            if not 0 < len(raw) <= MAX_PUBLIC_BYTES:
                raise ValueError("Community candidate payload size differs")
            save(store / name, raw)
        receipt_raw = read_bounded(store / FILES[0], MAX_HANDOFF)
        receipt = json.loads(receipt_raw)
        projection = json.loads(read_bounded(store / FILES[1], 16 << 20))
        if (sha(receipt_raw) != status["loader_receipt_sha256"] or receipt["generation"] != generation
                or projection["generation"] != generation
                or (notebook is not None and notebook[0] not in projection["items"])
                or projection["projection_sha256"] != receipt["cdn_projection_sha256"]):
            raise ValueError("Community candidate differs from the protected loader evidence")
        if not tree.exists():
            git(cdn, "fetch", "--quiet", "--no-tags", "origin", "refs/heads/main", timeout=115)
            if git(cdn, "rev-parse", "FETCH_HEAD") != parent:
                raise Pending("cdn_remote_changed_during_fetch")
            git(cdn, "worktree", "add", "--detach", str(tree), parent, timeout=175)
        tree_head = git(tree, "rev-parse", "HEAD")
        if tree_head != expected["parent"]:
            proof = json.loads(read_bounded(tree / "community/ko/generation-proof.json", MAX_HANDOFF))
            if (git(tree, "rev-parse", "HEAD^") != expected["parent"] or proof["generation"] != generation
                    or (note is not None and not (tree / note).is_file()) or git(tree, "status", "--porcelain")):
                raise Pending("cdn_worktree_parent_changed")
            save(transfer, canonical({**expected, "cdn_commit": tree_head}))
            return export_generation(status, store, cdn, scripts, env_file, locale_parent, fetch,
                                     notebook=notebook, stage_binding=stage_binding)
        if parent != expected["parent"]:
            raise Pending("cdn_remote_changed_during_candidate")
        preserve_locales = (tree / "community/locales").is_dir()
        preserve_covers = (tree / "community/ko/workshop/covers").is_dir()
        if preserve_locales or stage_binding is not None:
            verify_locale_parent(locale_parent, scripts, receipt["previous_generation"], parent)
        cmd = [sys.executable, "-B", str(scripts / "export_community_cdn.py"), "--env", str(env_file),
               "--cdn-root", str(tree), "--generation", generation, "--candidate-receipt", str(store / FILES[0]),
               "--candidate-projection", str(store / FILES[1]), "--generation-rows-file", str(store / FILES[2])]
        if preserve_locales or stage_binding is not None:
            cmd.extend(("--locale-parent", str(locale_parent)))
        report = json.loads(run(cmd, "community_export", timeout=210,
                                env={**os.environ, "WEBR_COMMUNITY_CDN_EXPORT_TRANSIENT_FAIL_OPEN": "false"}))
        if (report["generation"] != generation or report["export_deferred"] or not report["generation_complete"]
                or not report["workshop_complete"] or report["workshop_export"] != report["workshop_item_count"]
                or report.get("notebook_display_locales") != 23
                or (note is not None and not (tree / note).is_file())):
            raise ValueError("certified Community export is incomplete")
        if preserve_locales and (report.get("locale_count") != 23
                                 or report.get("locale_retained_article_count", 0) < 1
                                 or report.get("locale_changed_article_count") != 0
                                 or report.get("locale_removed_article_count") != 0):
            raise Pending("existing_community_locales_would_change")
        if preserve_covers and report.get("workshop_cover_asset_count", 0) < 1:
            raise Pending("existing_workshop_covers_would_change")
        git(tree, "add", "--", "community")
        git(tree, "diff", "--cached", "--check")
        staged = git(tree, "diff", "--cached", "--name-only").splitlines()
        if not staged or not all(name.startswith("community/") for name in staged):
            raise ValueError("Community CDN export staging differs")
        message = "Publish exact Web-R Community generation"
        if note is not None:
            message += " with verified Notebook"
        git(tree, "-c", "user.name=statground-r-project-bot", "-c", "user.email=actions@users.noreply.github.com",
            "commit", "-m", message)
        commit = git(tree, "rev-parse", "HEAD")
        save(transfer, canonical({**expected, "cdn_commit": commit}))
    predecessor = git(tree, "rev-parse", "HEAD^")
    saved_receipt = json.loads(read_bounded(store / FILES[0], MAX_HANDOFF))
    preserve_locales = (tree / "community/locales").is_dir()
    if preserve_locales or stage_binding is not None:
        verify_locale_parent(locale_parent, scripts, saved_receipt["previous_generation"], predecessor)
    exporter = load_module("projection_cdn_export", scripts / "export_community_cdn.py")
    key = exporter.content_secret(exporter.load_env(env_file))
    verify_workshop_editions_preserved(tree, predecessor, scripts, exporter.derive_key(key))
    if stage_binding is not None and git(tree, "diff", "--no-renames", "--name-only", "--diff-filter=DMT", predecessor, commit,
                                         "--", "community/ko/workshop/covers"):
        raise Pending("existing_workshop_cover_bytes_would_change")
    if parent == predecessor:
        git(tree, "push", "origin", "HEAD:refs/heads/main", timeout=145)
        if git(cdn, "ls-remote", "origin", "refs/heads/main").split()[0] != commit:
            raise Pending("published_cdn_identity")
    base = "https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@" + commit
    proof = tree / "community/ko/generation-proof.json"
    verify = [sys.executable, "-B", str(scripts / "verify_community_generation_cdn.py"), "--base-url", base,
              "--proof", str(proof), "--workshop-root", str(tree), "--attempts", "8", "--backoff-seconds", "5"]
    for name in ("community/ko/index.json", "community/ko/workshop/index.json"):
        verify.extend(("--asset", name, str(tree / name)))
    verified = json.loads(run(verify, "immutable_cdn_readback", timeout=175,
                              env={**os.environ, "R_ECOSYSTEM_CONTENT_KEY": key}))
    if preserve_locales and verified.get("locale_complete") is not True:
        raise Pending("immutable_locale_readback")
    if verified.get("notebook_display_verified_objects") != 23:
        raise Pending("immutable_notebook_display_readback")
    if note is not None:
        with urlopen(base + "/" + note, timeout=15) as retrieved:
            if retrieved.geturl() != base + "/" + note or retrieved.read(8 << 20) != (tree / note).read_bytes():
                raise ValueError("Notebook immutable CDN bytes differ")
    return {"generation": generation, "cdn_commit": commit, "proof_sha256": sha(proof.read_bytes()),
            "loader_receipt_sha256": status["loader_receipt_sha256"]}


def reconcile(args):
    publisher = load_module("projection_notebook_publisher", args.publisher)
    pending = pending_notebook(args.repository, args.state, publisher)
    if pending is None:
        return {"state": "nothing_due"}
    article, status = pending
    if status["state"] in {"reconcile_required", "loading", "publishing"}:
        return status
    private = Ed25519PrivateKey.from_private_bytes(read_bounded(args.signer, 32, os.geteuid()))
    if status["state"] != "candidate_loaded":
        return remote("submit", data=signed(private, "load", article))
    store = args.workspace / article["job_id"]
    store.mkdir(mode=0o700, exist_ok=True)
    locale_parent = args.locale_parent
    if "parent_authority" in status:
        locale_parent = store / "locale-parent.json"
        save(locale_parent, canonical(status["parent_authority"]))
    handoff = export_candidate(article, status, store, args.cdn, args.export_scripts, args.env_file, locale_parent)
    return remote("submit", data=signed(private, "publish", article, handoff))


def reconcile_community(args):
    status = remote("community-status")
    if status["state"] in {"live_verified", "superseded"}:
        stage_id = status["stage_job_id"]
        if not HASH.fullmatch(stage_id):
            raise ValueError("Community terminal stage identity differs")
        store = args.workspace / stage_id
        tree = store / "cdn"
        if tree.exists():
            record = json.loads(read_bounded(store / "cdn-transfer.json", MAX_HANDOFF, os.geteuid()))
            if record["stage_binding"]["stage_job_id"] != stage_id or git(tree, "rev-parse", "HEAD") != record["cdn_commit"]:
                raise Pending("community_worktree_cleanup_identity_differs")
            git(args.cdn, "worktree", "remove", str(tree))
    if status["state"] != "candidate_loaded":
        return status
    stage_id = status["stage_job_id"]
    if not HASH.fullmatch(stage_id):
        raise ValueError("Community stage identity differs")
    bundle = remote("community-export", stage_id)
    transfer = bundle["transfer"]
    if (transfer["stage_job_id"] != stage_id or transfer["stage_receipt_sha256"] != status["stage_receipt_sha256"]
            or transfer["parent_sha256"] != status["parent_sha256"]
            or bundle["parent_authority"] != status["parent_authority"]):
        raise Pending("community_stage_changed_during_exchange")
    private = Ed25519PrivateKey.from_private_bytes(read_bounded(args.signer, 32, os.geteuid()))
    store = args.workspace / stage_id
    store.mkdir(mode=0o700, exist_ok=True)
    locale_parent = store / "locale-parent.json"
    save(locale_parent, canonical(bundle["parent_authority"]))
    files = {name: base64.b64decode(raw, validate=True) for name, raw in bundle["files"].items()}
    handoff = export_scheduled_candidate(transfer, files, stage_id, store, args.cdn, args.export_scripts,
                                         args.env_file, locale_parent)
    return remote("community-submit", stage_id, data=sign_community_cdn(private, transfer, handoff))


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--community", action="store_true")
    for name in ("workspace", "cdn", "signer", "env-file", "export-scripts"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("repository", "state", "publisher"):
        parser.add_argument("--" + name, type=Path)
    parser.add_argument("--locale-parent", type=Path)
    args = parser.parse_args()
    if not args.community and any(getattr(args, name) is None for name in ("repository", "state", "publisher")):
        parser.error("Notebook mode requires --repository, --state and --publisher")
    args.workspace.mkdir(mode=0o700, exist_ok=True)
    with (args.workspace / "controller.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            result = reconcile_community(args) if args.community else reconcile(args)
        except (OSError, KeyError, ValueError, TypeError, subprocess.SubprocessError, Pending) as error:
            result = {"state": "queued", "stage": str(error) if isinstance(error, Pending) else type(error).__name__}
        print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
