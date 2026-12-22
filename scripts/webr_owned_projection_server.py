"""Run the existing Community projection with the protected local publisher principal."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import UUID

from cryptography.exceptions import InvalidSignature

from webr_owned_projection_protocol import (
    GENERATION, HASH, MAX_HANDOFF, MAX_PUBLIC_BYTES, NOTEBOOK_FIELDS, ORIGINS,
    canonical, read_bounded, save, sha, verify,
)

ROOT = Path("/var/lib/webr-owned-notebook-projection")
SETTINGS = Path("/etc/webr-owned-notebook-projection.json")
OWNER_INPUTS = Path("/var/lib/webr-community-publication-inputs")
REQUESTER = 1000
RUNNER = (994, 971)
SQL_DIR = "docker-compose/50005_Clickhouse_Statground"
ENDPOINTS = ("s1r1", "s1r2", "s2r1", "s2r2")
TARGETS = ",".join((
    "local:mart_webr.community_feed_snapshot_v1_local",
    "local:mart_webr.community_feed_generation_proof_v1_local",
    "replica:mart_webr.community_feed_publish_lease_v1_local",
    "replica:mart_webr.community_feed_generation_marker_v1_local",
    "replica:mart_webr.community_feed_serving_pointer_v1_local",
    "replica:mart_webr.community_publication_reader_transition_ack_v2_local",
))
NATIVE_PUBLISH_STAGES = frozenset("""
    ack_privileges reconcile inventory_preflight preflight candidate_validation candidate_stage lease
    inventory_marker current_marker clock ack_residue marker_insert marker_sync lease_prepare
    marker_prepare evidence_prepare inventory_prepare current_prepare reader_inventory prepare
    lease_pre_pointer inventory_pre_pointer evidence_pre_pointer current_pre_pointer marker_pre_pointer
    commit_budget abort pointer_insert pointer_sync lease_post_pointer current_post_pointer
    commit_release_finalize pointer_readback inventory_post_pointer evidence_post_pointer commit
    committed_readers release_ack_sync release_ack finalize
""".split())
PRELEASE_FAILURE_PREFIX = "candidate artifact staging failed before acquiring a publication lease: "


class Hold(RuntimeError):
    def __init__(self, phase, native_diagnostic=None):
        super().__init__(phase)
        self.native_diagnostic = native_diagnostic or {}


def native_publish_diagnostic(stderr):
    """Keep only reviewed stages and numeric timings from the publisher."""
    diagnostic = {}
    timings = []
    for line in stderr.splitlines():
        if len(line) > 2048:
            continue
        try:
            entry = json.loads(line)
        except (UnicodeDecodeError, ValueError, RecursionError):
            continue
        if not isinstance(entry, dict):
            continue
        stage = entry.get("stage")
        if (entry.get("schema") == "webr.community.publish-stage.v1"
                and isinstance(stage, str) and stage in NATIVE_PUBLISH_STAGES
                and type(entry.get("returned")) is bool):
            diagnostic["last_stage"] = stage
            if not entry["returned"]:
                diagnostic["last_failed_stage"] = stage
            elapsed_ms = entry.get("elapsed_ms")
            if len(timings) < 64 and type(elapsed_ms) is int and 0 <= elapsed_ms <= 3600000:
                timings.append({"stage": stage, "elapsed_ms": elapsed_ms, "returned": entry["returned"]})
        error = entry.get("error")
        if entry.get("status") != "blocked" or not isinstance(error, str):
            continue
        if error == "candidate artifact runtime qualification was refused":
            diagnostic["reason"] = "runtime_qualification"
        elif error == "candidate artifact runtime source pins are not bound":
            diagnostic["reason"] = "source_qualification"
        elif error.startswith(PRELEASE_FAILURE_PREFIX):
            reason = error.removeprefix(PRELEASE_FAILURE_PREFIX)
            if reason in ("candidate_validation", "candidate_stage"):
                diagnostic["reason"] = reason
            elif match := re.fullmatch(r"(leader_request|receipt_validation) \(reader ([12])\)", reason):
                diagnostic.update(reason=match[1], reader_ordinal=int(match[2]))
    if timings:
        diagnostic["stage_timings"] = timings
    return diagnostic


def command(argv, phase, timeout, env=None, cwd=None):
    result = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            timeout=timeout, check=False, env=env, cwd=cwd)
    diagnostic = native_publish_diagnostic(result.stderr) if phase == "native_publish" else None
    if result.returncode:
        raise Hold(phase, diagnostic)
    if diagnostic and "stage_timings" in diagnostic:
        try:
            print(json.dumps({"event": "community_publication_stage_timings", "stages": diagnostic["stage_timings"]}),
                  flush=True)
        except OSError:
            pass  # Observation output cannot change the publication result.
    return result.stdout


def status_file(job_id):
    return ROOT / "outbox" / (job_id + ".json")


def note(article, phase, **evidence):
    state = {"state": phase, "job_id": article["job_id"], "article_sha256": sha(canonical(article)), **evidence}
    body = canonical(state)
    save(ROOT / "state" / (article["job_id"] + ".json"), body)
    save(status_file(article["job_id"]), body, owner=(REQUESTER, REQUESTER))
    log = {"job_id": article["job_id"], "state": phase}
    if "native_diagnostic" in evidence:
        log["native_diagnostic"] = evidence["native_diagnostic"]
    print(json.dumps(log), flush=True)
    return state


def read_status(job_id, *, published=False):
    path = status_file(job_id) if published else ROOT / "state" / (job_id + ".json")
    owner = REQUESTER if published else 0
    return json.loads(read_bounded(path, MAX_HANDOFF, owner)) if path.exists() else {}


def request_json(origin, route, data):
    req = Request(origin + route, data=urlencode(data).encode(),
                  headers={"Origin": origin, "Cache-Control": "no-cache",
                           "X-Statground-Synthetic-Probe": "true"})
    with urlopen(req, timeout=10) as response:
        if response.geturl() != req.full_url:
            raise Hold("reader_redirect")
        raw = response.read((8 << 20) + 1)
    if len(raw) > 8 << 20:
        raise Hold("reader_limit")
    return json.loads(raw)


def require_idle_runner():
    workers = command(["/usr/bin/ps", "-U", str(RUNNER[0]), "-o", "comm="], "runner_status", 5)
    if not all(x in {"MainThread", "Runner.Listener", "runsvc.sh"} for x in workers.decode().split()):
        raise Hold("runner_busy")


def check_readers(article):
    title = None
    for origin in ORIGINS:
        value = request_json(origin, "/webr/ajax_get_notebook_data/",
                             {"notebook_id": article["uuid"], "source_only": "true"})
        if (value.get("ok") is not True or value.get("can_edit") is not False
                or sha(canonical({field: value["item"][field] for field in NOTEBOOK_FIELDS})) != article["rendered_sha256"]):
            raise Hold("reader_document")
        title = value["item"]["title"]
    # Title search uses the actual selected testgo catalogue and remains valid
    # when a previous dated article is retried after its original list page.
    listing = request_json(ORIGINS[0], "/blank/ajax_board/get_article_list/",
                           {"tag": "notebook", "page": 1, "search_scope": "title", "txt_search": title})
    path = "/webr/notebook/view/" + article["uuid"] + "/"
    if (listing.get("ok") is False or any(listing.get(k) for k in ("pending", "partial", "partial_sections"))
            or sum(x.get("url") == path and x.get("title") == title for x in listing["list"].values()) != 1):
        raise Hold("testgo_title_search")


class Native:
    def __init__(self, config, job):
        self.source = Path(config["source"]).resolve(strict=True)
        self.sql = self.source / "statground-sql" / SQL_DIR
        self.repo_sql = self.source / "statground-sql"
        self.head = config["data_commit"]
        self.sql_head = config["sql_commit"]
        self.workspace = job
        self.runtime = job / "runtime"
        self.client = config["clickhouse_client"]
        self.env = {
            "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "TZ": "UTC",
            # The native owner loader also runs outside workflow jobs. These
            # context keys bind its source, actual owner and runtime directory.
            "RUNNER_NAME": "webr-community-publisher-local", "RUNNER_ENVIRONMENT": "self-hosted",
            "GITHUB_REPOSITORY": "statground/Statground_Data_R-project", "GITHUB_SHA": self.head,
            "RUNNER_TEMP": str(job), "GIT_CONFIG_COUNT": "2",
            "GIT_CONFIG_KEY_0": "safe.directory", "GIT_CONFIG_VALUE_0": str(self.source),
            "GIT_CONFIG_KEY_1": "safe.directory", "GIT_CONFIG_VALUE_1": str(self.repo_sql),
        }
        if (self.git_head(self.source) != self.head or self.git_head(self.repo_sql) != self.sql_head
                or command([self.client, "--version"], "client", 8).decode().find(config["client_version"]) < 0):
            raise Hold("source_or_client_identity")
        self.endpoints = [arg for name in ENDPOINTS
                          for arg in ("--endpoint", f"{name}={self.runtime}/endpoints/{name}.xml")]

    @staticmethod
    def git_head(repo):
        return command(["/usr/bin/git", "-C", str(repo), "rev-parse", "HEAD"], "source_git", 8).decode().strip()

    def execute(self, program, arguments, phase, timeout):
        return command(["/usr/sbin/runuser", "-u", "webr-community-runner", "--", "/usr/bin/python3", "-B",
                        str(program), *arguments], phase, timeout, self.env, self.source)

    def pressure(self):
        sys.path.insert(0, str(self.source / "scripts"))
        try:
            import clickhouse_pressure_gate as gate
            query = gate.build_pressure_query(gate.load_targets({gate.TARGET_ENV: TARGETS}))
            row = json.loads(command(["/usr/bin/docker", "exec", "Clickhouse_S1_R1", "clickhouse-client",
                                      "--query", query], "pressure_read", 24))
            row.update(expected_endpoint_hostname="clickhouse-s1-r1", expected_replica_target_count=4,
                       expected_local_target_count=2)
            if gate.evaluate(row, gate.load_thresholds({})):
                raise Hold("pressure_gate")
        finally:
            sys.path.pop(0)

    def materialize(self):
        program = self.source / "scripts/materialize_community_publication_runtime.py"
        binding = self.workspace / "owner-input-binding.json"
        manifest = OWNER_INPUTS / "manifest.json"
        original = sha(read_bounded(manifest, MAX_HANDOFF, RUNNER[0]))
        arguments = ["--native-owner", "--owner-input-dir", str(OWNER_INPUTS),
                     "--source-sha", self.head, "--sql-sha", self.sql_head]
        existing = self.runtime.is_dir()
        if existing:
            if not binding.is_file() or json.loads(read_bounded(binding, MAX_HANDOFF, 0)) != original:
                raise Hold("notebook_owner_inputs_changed")
            arguments.append("--validate-inputs")
        else:
            arguments.extend(("--runtime-dir", str(self.runtime), "--runner-temp", str(self.workspace)))
        self.execute(program, arguments, "notebook_owner_inputs", 30)
        if sha(read_bounded(manifest, MAX_HANDOFF, RUNNER[0])) != original:
            raise Hold("notebook_owner_inputs_changed")
        if not existing:
            save(binding, canonical(original))

    def now(self):
        value = command(["/usr/sbin/runuser", "-u", "webr-community-runner", "--", self.client,
                         "--config-file", str(self.runtime / "endpoints/s1r1.xml"),
                         "--query", "SELECT toString(now64(6, 'UTC')) FORMAT TSVRaw"],
                        "database_clock", 12, self.env).decode().strip()
        if not GENERATION.fullmatch(value):
            raise Hold("database_clock_format")
        return value

    def load(self, article):
        raw, loaded = self.load_candidate(
            lambda generation: note(article, "loading", generation=generation),
        )
        receipt = json.loads(raw)
        if article["uuid"] not in loaded["items"]:
            raise Hold("expected_notebook_projection")
        save(self.workspace / "loader-receipt.json", raw)
        return receipt

    def load_candidate(self, before_write, *, expected_parent=None):
        program = self.sql / "webr_community_generation_loader.py"
        common = ["--clickhouse-client", self.client, *self.endpoints]
        first = self.now()
        readback = json.loads(self.execute(program, ["preflight", "--generation", first, *common],
                                           "loader_preflight", 120))
        if readback.get("status") != "preflight_pass" or not readback.get("previous_generation"):
            raise Hold("prior_generation_missing")
        if (expected_parent is not None
                and self.current_parent(readback["previous_generation"]) != expected_parent):
            raise Hold("candidate_parent_changed")
        self.pressure()
        generation = self.now()
        if generation == first:
            raise Hold("fresh_generation_missing")
        before_write(generation)
        projection = self.workspace / "candidate-cdn-projection.json"
        raw = self.execute(program, ["load", "--generation", generation, "--cdn-projection-output",
                                     str(projection), *common], "native_load", 200)
        receipt = json.loads(raw)
        if (receipt["generation"] != generation or receipt["status"] != "candidate_loaded"
                or receipt["previous_generation"] != readback["previous_generation"]
                or receipt["visible_row_count"] <= 0 or receipt["cdn_item_count"] <= 0):
            raise Hold("loader_receipt")
        loaded = json.loads(read_bounded(projection, 16 << 20, RUNNER[0]))
        if loaded["projection_sha256"] != receipt["cdn_projection_sha256"]:
            raise Hold("candidate_projection_changed")
        return raw, loaded

    def current_parent(self, generation, *, expected_fence=None):
        script = self.workspace / "read-parent.py"
        save(script, b'''import json
from pathlib import Path
import sys

sys.path.insert(0, sys.argv[1])
from webr_community_generation_publisher import Client, Endpoint, Publisher, ENDPOINT_NAMES

runtime = Path(sys.argv[2])
endpoints = [Endpoint(name, runtime / "endpoints" / f"{name}.xml") for name in ENDPOINT_NAMES]
publisher = Publisher(Client(Path(sys.argv[3]), endpoints), endpoints)
current = publisher.latest_state()
print(json.dumps({"authority": current.authority(), "fence_token": current.fence_token}))
''', owner=RUNNER)
        readback = json.loads(self.execute(script, [str(self.sql), str(self.runtime), self.client],
                                           "read_candidate_parent", 36))
        authority = readback["authority"]
        if authority["generation"] != generation:
            raise Hold("candidate_parent_changed")
        if expected_fence is not None and readback["fence_token"] != expected_fence:
            raise Hold("candidate_serving_fence_changed")
        return authority

    def capture_public_rows(self, generation):
        rows = self.workspace / "candidate-public-rows.jsonl"
        if not rows.is_file():
            self.execute(self.source / "scripts/dump_community_generation_rows.py",
                         ["--client", self.client, "--config", str(self.runtime / "endpoints/s1r1.xml"),
                          "--generation", generation, "--output", str(rows)], "public_candidate_rows", 140)
        return rows

    def export(self, article, receipt):
        parent = self.current_parent(receipt["previous_generation"])
        rows = self.capture_public_rows(receipt["generation"])
        output = ROOT / "outbox" / article["job_id"]
        output.mkdir(mode=0o700, exist_ok=True)
        descriptor = os.open(output, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            if os.fstat(descriptor).st_uid != os.geteuid():
                raise Hold("candidate_outbox_owner")
            for name in ("loader-receipt.json", "candidate-cdn-projection.json", rows.name):
                save(output / name, read_bounded(self.workspace / name, MAX_PUBLIC_BYTES),
                     owner=(REQUESTER, REQUESTER))
            # The worker's restrictive umask is still needed for the files.
            os.fchmod(descriptor, 0o711)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        note(article, "candidate_loaded", generation=receipt["generation"],
             loader_receipt_sha256=sha((output / "loader-receipt.json").read_bytes()), parent_authority=parent)

    def publish(self, article, handoff, selected_parent):
        stored = read_bounded(self.workspace / "loader-receipt.json", MAX_HANDOFF, 0)
        receipt = json.loads(stored)
        if receipt["generation"] != handoff["generation"] or sha(stored) != handoff["loader_receipt_sha256"]:
            raise Hold("loader_receipt_changed")
        result = self.publish_candidate(
            receipt, handoff.get("cdn_commit"), handoff.get("proof_sha256"), selected_parent,
            lambda: note(article, "publishing", generation=handoff["generation"], cdn_commit=handoff["cdn_commit"]),
        )
        save(self.workspace / "publication-receipt.json", canonical(result))
        note(article, "released", receipt=result, cdn_commit=handoff["cdn_commit"])
        shutil.rmtree(self.runtime)

    def publish_candidate(self, receipt, cdn_commit, proof_sha256, selected_parent, before_write):
        generation = receipt["generation"]
        parent = self.current_parent(receipt["previous_generation"])
        if parent != selected_parent:
            raise Hold("candidate_parent_changed")
        if (not isinstance(cdn_commit, str) or not re.fullmatch(r"[0-9a-f]{40}", cdn_commit)
                or not isinstance(proof_sha256, str) or not HASH.fullmatch(proof_sha256)):
            raise Hold("candidate_cdn_identity")
        base = "https://cdn.jsdelivr.net/gh/statground/web-r_CDN2_community@" + cdn_commit
        address = base + "/community/ko/generation-proof.json"
        with urlopen(address, timeout=20) as response:
            if response.geturl() != address:
                raise Hold("cdn_redirect")
            raw = response.read(MAX_HANDOFF + 1)
        if len(raw) > MAX_HANDOFF or sha(raw) != proof_sha256:
            raise Hold("cdn_proof_changed")
        witness = json.loads(raw)
        if witness["generation"] != generation or witness["complete"] is not True:
            raise Hold("cdn_proof_generation")
        proof = self.workspace / "generation-proof.json"
        save(proof, raw, owner=RUNNER)
        common = ["--generation", generation, "--cdn-proof", str(proof), "--cdn-base-url", base,
                  "--reader-inventory", str(self.runtime / "reader-inventory.json"),
                  "--clickhouse-client", self.client, *self.endpoints]
        program = self.sql / "webr_community_generation_publisher.py"
        preflight = json.loads(self.execute(program, ["preflight", *common], "publisher_preflight", 140))
        if (preflight["status"] != "preflight_pass" or preflight["reader_count"] != 2
                or preflight["current_generation"] != receipt["previous_generation"]):
            raise Hold("publisher_parent_generation")
        launcher = self.workspace / "publish.py"
        save(launcher, (
            "import sys\n"
            "from pathlib import Path\n"
            f"sys.path.insert(0, str(Path({str(self.source)!r}) / 'scripts'))\n"
            "from materialize_community_publication_runtime import invoke_prelease_publisher\n"
            "raise SystemExit(invoke_prelease_publisher(sys.argv[1:]))\n"
        ).encode(), owner=RUNNER)
        self.pressure()
        before_write()
        raw = self.execute(launcher, ["publish", *common, "--reader-timeout-seconds", "90",
                                      "--expected-parent-authority-sha256", sha(canonical(parent))],
                           "native_publish", 850)
        result = json.loads(raw.splitlines()[-1])
        if (result["status"] not in {"released", "already_released"} or result["generation"] != generation
                or result["reader_count"] != 2 or result["withdrawal_ack"] is not True or result["fence_token"] <= 0
                or UUID(result["ack_uuid"]).int == 0 or UUID(result["transition_id"]).int == 0):
            raise Hold("native_publication_receipt")
        return result


def run_request(request):
    article = request["article"]
    job_id = article["job_id"]
    state = read_status(job_id)
    if state and state["article_sha256"] != sha(canonical(article)):
        raise ValueError("projection job identity is already bound")
    if state:
        # Repair the exported status if the worker was stopped between the
        # authoritative checkpoint and the unprivileged status mirror.
        save(status_file(job_id), canonical(state), owner=(REQUESTER, REQUESTER))
    work = ROOT / "jobs" / job_id
    if state.get("state") in {"released", "publishing", "reconcile_required"}:
        return
    if state.get("state") == "loading" and not (work / "loader-receipt.json").is_file():
        note(article, "reconcile_required", stage="interrupted_native_load", generation=state["generation"])
        return
    if request["operation"] == "publish" and state.get("state") != "candidate_loaded":
        return
    if request["operation"] == "load" and state.get("state") == "candidate_loaded":
        return
    try:
        require_idle_runner()
        check_readers(article)
        config = json.loads(read_bounded(SETTINGS, MAX_HANDOFF, 0))
        if not work.exists():
            work.mkdir(mode=0o700)
            os.chown(work, *RUNNER)
        native = Native(config, work)
        native.pressure()
        native.materialize()
        if request["operation"] == "publish":
            native.publish(article, request["handoff"], state["parent_authority"])
        else:
            receipt = work / "loader-receipt.json"
            loaded = json.loads(read_bounded(receipt, MAX_HANDOFF, 0)) if receipt.exists() else native.load(article)
            native.export(article, loaded)
    except (Hold, OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError) as error:
        last = read_status(job_id)
        if last.get("state") == "released":
            print(json.dumps({"job_id": job_id, "state": "released", "cleanup": "pending"}), flush=True)
            return
        detail = str(error) if isinstance(error, Hold) else type(error).__name__
        if (last.get("state") == "publishing" or last.get("state") == "loading"
                and not (work / "loader-receipt.json").is_file()):
            evidence = {"native_diagnostic": error.native_diagnostic} if (
                isinstance(error, Hold) and error.native_diagnostic) else {}
            note(article, "reconcile_required", stage=detail, generation=last["generation"], **evidence)
        elif request["operation"] == "publish":
            evidence = {name: state[name] for name in ("generation", "loader_receipt_sha256", "parent_authority")
                        if name in state}
            note(article, "candidate_loaded", stage=detail, **evidence)
        else:
            note(article, "queued", stage=detail)


def server():
    if os.geteuid() != 0 or socket.gethostname().lower() != "server-web":
        raise SystemExit("projection runner identity differs")
    with (ROOT / "worker.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for path in sorted((ROOT / "inbox").glob("*.json"))[:4]:
            try:
                request = verify(read_bounded(path, MAX_HANDOFF, REQUESTER))
                expected = request["article"]["job_id"] + "." + request["operation"] + ".json"
                if path.name != expected:
                    raise ValueError("projection filename differs")
                run_request(request)
            except (InvalidSignature, ValueError, TypeError, KeyError, OSError) as error:
                print(json.dumps({"state": "rejected", "reason": type(error).__name__}), flush=True)
            finally:
                path.unlink(missing_ok=True)


def exchange(action, job_id=None):
    if os.geteuid() != REQUESTER:
        raise SystemExit("projection requester identity differs")
    if action == "submit":
        data = sys.stdin.buffer.read(MAX_HANDOFF + 1)
        msg = verify(data)
        article = msg["article"]
        job_id = article["job_id"]
        path = ROOT / "inbox" / (job_id + "." + msg["operation"] + ".json")
        old = read_status(job_id, published=True)
        if old and old["article_sha256"] != sha(canonical(article)):
            raise ValueError("projection job identity is already bound")
        if old.get("state") not in {"released", "reconcile_required", "loading", "publishing"}:
            if not path.exists():
                save(path, data)
            elif read_bounded(path, MAX_HANDOFF, REQUESTER) != data:
                raise ValueError("different projection handoff already queued")
        return old or {"state": "queued", "job_id": job_id}
    if job_id is None or not HASH.fullmatch(job_id):
        raise ValueError("projection job identity required")
    state = read_status(job_id, published=True)
    if action == "status":
        return state or {"state": "unknown", "job_id": job_id}
    if state.get("state") != "candidate_loaded":
        raise ValueError("projection generation is not ready")
    path = ROOT / "outbox" / job_id
    import base64
    return {name: base64.b64encode(read_bounded(path / name, MAX_PUBLIC_BYTES, REQUESTER)).decode()
            for name in ("loader-receipt.json", "candidate-cdn-projection.json", "candidate-public-rows.jsonl")}


def main():
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("run", "submit", "status", "export", "community-tick", "community-drain",
                                        "community-status", "community-export", "community-submit"))
    cli.add_argument("job_id", nargs="?")
    arguments = cli.parse_args()
    if arguments.action == "run":
        server()
    elif arguments.action.startswith("community-"):
        from webr_owned_community_worker import main as community

        return community(arguments.action, arguments.job_id)
    else:
        print(json.dumps(exchange(arguments.action, arguments.job_id), sort_keys=True))


if __name__ == "__main__":
    main()
