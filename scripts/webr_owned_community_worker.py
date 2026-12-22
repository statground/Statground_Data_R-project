"""Exchange a scheduled Community candidate across the existing owner hosts."""

import base64
from datetime import datetime, timezone
import fcntl
import json
import os
import shutil
import stat
import subprocess
import sys

from cryptography.exceptions import InvalidSignature

from export_community_cdn import go_canonical_json_bytes
from owned_publication import Blocked, COMMUNITY_NATIVE_RELEASE_JOB, Jobs, private_path, verify_receipt
from webr_community_candidate_release import publish_scheduled_candidate
from webr_community_candidate_stage import scheduled_candidate_transfer, stage_scheduled_candidate
from webr_owned_community_schedule import COMMUNITY_SETTINGS, PUBLISHER_PREFLIGHT_JOB, native_readback, request_at, run_slot
from webr_owned_projection_protocol import (COMMUNITY_EXPORT_FILES, HASH, MAX_HANDOFF, MAX_PUBLIC_BYTES, canonical,
                                            community_cdn_message, read_bounded, save, sha, verify_community_cdn)


class CommunityWorker:
    def __init__(self, projection, source_settings=COMMUNITY_SETTINGS):
        self.projection = projection
        self.source_settings = source_settings
        root = projection.ROOT
        self.private = root / "community-schedule"
        self.inbox = root / "community-inbox"
        self.outbox = root / "community-outbox"

    def status(self):
        try:
            return json.loads(read_bounded(self.outbox / "active.json", MAX_HANDOFF, self.projection.REQUESTER))
        except FileNotFoundError:
            return {"state": "nothing_due"}

    def exchange(self, action, stage_id=None, raw=None):
        status = self.status()
        if action == "community-status":
            return status
        if not isinstance(stage_id, str) or not HASH.fullmatch(stage_id):
            raise ValueError("Community stage identity required")
        if action == "community-submit" and status.get("state") == "live_verified" and status["stage_job_id"] == stage_id:
            return status
        if status.get("state") != "candidate_loaded" or status["stage_job_id"] != stage_id:
            raise ValueError("Community candidate is not available")
        if action == "community-export":
            directory = self.outbox / stage_id
            transfer = json.loads(read_bounded(directory / "transfer.json", MAX_HANDOFF, self.projection.REQUESTER))
            if transfer["stage_job_id"] != stage_id or set(transfer["file_sha256"]) != set(COMMUNITY_EXPORT_FILES):
                raise ValueError("Community transfer identity differs")
            files = {name: base64.b64encode(read_bounded(directory / name, MAX_PUBLIC_BYTES,
                                                        self.projection.REQUESTER)).decode()
                     for name in COMMUNITY_EXPORT_FILES}
            return {"transfer": transfer, "parent_authority": status["parent_authority"], "files": files}
        if action != "community-submit":
            raise ValueError("Community exchange action differs")
        message = community_cdn_message(raw)
        if (message["stage_job_id"] != stage_id or message["stage_receipt_sha256"] != status["stage_receipt_sha256"]
                or message["parent_sha256"] != status["parent_sha256"]):
            raise ValueError("Community submission differs from the active candidate")
        path = self.inbox / (stage_id + ".json")
        fd = os.open(self.inbox / ".submit.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "rb+") as lock:
            metadata = os.fstat(lock.fileno())
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != self.projection.REQUESTER or metadata.st_mode & 0o077:
                raise ValueError("Community submission lock custody differs")
            fcntl.flock(lock, fcntl.LOCK_EX)
            if path.exists():
                if read_bounded(path, MAX_HANDOFF, self.projection.REQUESTER) != raw:
                    raise ValueError("different Community handoff already queued")
            else:
                save(path, raw)
        return {"state": "queued", "stage_job_id": stage_id}

    def checkpoint(self, active, **visible):
        active = {**active, "visible": visible}
        save(self.private / "active.json", canonical(active))
        return self.mirror(active)

    def mirror(self, active):
        status = {"state": active["state"], "run_key": active["run_key"], **active["visible"]}
        requester = self.projection.REQUESTER
        try:
            mirrored = self.status()
        except (OSError, ValueError):
            mirrored = None
        if status != mirrored:
            save(self.outbox / "active.json", canonical(status), owner=(requester, requester))
        return status

    def finish_obsolete_slot(self, jobs, key, active, preflight, config):
        """Close a candidate overtaken by a different verified public generation."""
        slot = datetime.fromisoformat(active["run_key"])
        release_key = request_at(slot, active["data_commit"], COMMUNITY_NATIVE_RELEASE_JOB)["idempotency_key"]
        attempt = jobs.by_idempotency_key(release_key)
        if attempt is not None and attempt["state"] not in {"queued", "running", "validated", "test_verified"}:
            return False
        current = run_slot(jobs, key, preflight, lambda: native_readback(self.projection, config, PUBLISHER_PREFLIGHT_JOB))
        if current["state"] != "test_verified":
            return False
        evidence = verify_receipt(key, current["receipt"])["evidence"]
        new_parent = evidence["parent_generation"]
        previous = active["parent"]["generation"]
        active_stage = jobs.get(active["stage_job_id"])
        candidate = verify_receipt(key, active_stage["receipt"])["evidence"]["generation"]
        if new_parent <= previous or new_parent == candidate:
            return False
        self.checkpoint({**active, "state": "superseded"}, stage_job_id=active["stage_job_id"], surviving_generation=new_parent)
        (self.inbox / (active["stage_job_id"] + ".json")).unlink(missing_ok=True)
        return True

    def remove_runtime(self, active):
        if not HASH.fullmatch(active["preflight_job_id"]):
            raise Blocked("community_active_workspace_differs")
        workspace = self.projection.ROOT / "jobs" / ("community-" + active["preflight_job_id"])
        runtime = workspace / "runtime"
        try:
            metadata = runtime.lstat()
        except FileNotFoundError:
            return
        if (runtime.resolve() != runtime or not stat.S_ISDIR(metadata.st_mode)
                or (metadata.st_uid, metadata.st_gid) != self.projection.RUNNER or metadata.st_mode & 0o077):
            raise Blocked("community_runtime_cleanup_custody_differs")
        shutil.rmtree(runtime)

    def run(self, now, *, schedule):
        worker = self.projection
        private_path(self.private, directory=True)
        key = bytes.fromhex(private_path(self.private / "receipt.key").read_text().strip())
        public_key = bytes.fromhex(private_path(self.private / "cdn-public.key").read_text().strip())
        if len(key) != 32 or len(public_key) != 32:
            raise ValueError("Community owner keys differ")
        config = json.loads(read_bounded(self.source_settings, MAX_HANDOFF, os.geteuid()))
        jobs = Jobs(self.private / "jobs")
        try:
            active = json.loads(read_bounded(self.private / "active.json", MAX_HANDOFF, os.geteuid()))
        except FileNotFoundError:
            active = None
        if active is not None:
            self.mirror(active)
        preflight = request_at(now, config["data_commit"], PUBLISHER_PREFLIGHT_JOB)
        if (active is not None and active["state"] == "candidate_loaded" and schedule
                and active["run_key"] < preflight["run_key"]):
            worker.require_idle_runner()
            if self.finish_obsolete_slot(jobs, key, active, preflight, config):
                active = {**active, "state": "superseded"}
        if active is None or active["state"] in {"live_verified", "superseded"}:
            if active is not None:
                self.remove_runtime(active)
            if not schedule or active is not None and active["run_key"] >= preflight["run_key"]:
                return self.status()
            worker.require_idle_runner()
            checked = run_slot(jobs, key, preflight, lambda: native_readback(worker, config, PUBLISHER_PREFLIGHT_JOB))
            if checked["state"] != "test_verified":
                return {"state": checked["state"], "run_key": preflight["run_key"]}
            active = {"state": "staging", "run_key": preflight["run_key"], "preflight_job_id": checked["job_id"],
                      "data_commit": config["data_commit"], "sql_commit": config["sql_commit"]}
            self.checkpoint(active)
        if active["state"] == "blocked":
            return self.status()
        if (active["data_commit"] != config["data_commit"] or active["sql_commit"] != config["sql_commit"]
                or not HASH.fullmatch(active["preflight_job_id"])):
            raise Blocked("community_active_worker_source_differs")
        if active["state"] == "candidate_loaded" and not (self.inbox / (active["stage_job_id"] + ".json")).exists():
            return self.status()
        worker.require_idle_runner()
        workspace = worker.ROOT / "jobs" / ("community-" + active["preflight_job_id"])
        if not workspace.exists():
            if active["state"] != "staging":
                raise Blocked("community_active_workspace_missing")
            workspace.mkdir(mode=0o700)
            os.chown(workspace, *worker.RUNNER)
        metadata = workspace.lstat()
        if (not stat.S_ISDIR(metadata.st_mode) or stat.S_IMODE(metadata.st_mode) != 0o700
                or (metadata.st_uid, metadata.st_gid) != worker.RUNNER):
            raise Blocked("community_active_workspace_differs")
        native = worker.Native(config, workspace)
        if active["state"] == "staging":
            stage = stage_scheduled_candidate(jobs, key, datetime.fromisoformat(active["run_key"]),
                                               active["preflight_job_id"], native)
            if stage["state"] == "blocked":
                return self.checkpoint({**active, "state": "blocked"}, reason=stage["reason"])
            if stage["state"] != "validated":
                return self.status()
            transfer, files = scheduled_candidate_transfer(stage, key, workspace)
            parent = native.current_parent(json.loads(files["loader-receipt.json"])["previous_generation"])
            if sha(go_canonical_json_bytes(parent)) != transfer["parent_sha256"]:
                raise Blocked("community_transfer_parent_changed")
            directory = self.outbox / stage["job_id"]
            directory.mkdir(mode=0o711, exist_ok=True)
            metadata = directory.lstat()
            if not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.geteuid() or metadata.st_mode & 0o022:
                raise Blocked("community_outbox_custody_differs")
            requester = worker.REQUESTER
            for name, raw in {**files, "transfer.json": canonical(transfer)}.items():
                save(directory / name, raw, owner=(requester, requester))
            os.chmod(directory, 0o711)
            return self.checkpoint({**active, "state": "candidate_loaded", "parent": parent, "stage_job_id": stage["job_id"]},
                                   stage_job_id=stage["job_id"], parent_authority=parent,
                                   stage_receipt_sha256=transfer["stage_receipt_sha256"], parent_sha256=transfer["parent_sha256"])
        if active["state"] != "candidate_loaded":
            raise Blocked("community_active_phase_differs")
        stage_id = active["stage_job_id"]
        if not HASH.fullmatch(stage_id):
            raise Blocked("community_active_stage_identity_differs")
        path = self.inbox / (stage_id + ".json")
        try:
            message = verify_community_cdn(read_bounded(path, MAX_HANDOFF, worker.REQUESTER), public_key)
            if message["stage_job_id"] != stage_id:
                raise ValueError("Community handoff path differs")
        except FileNotFoundError:
            return self.status()
        except (InvalidSignature, ValueError, TypeError, KeyError):
            path.unlink(missing_ok=True)
            return {"state": "rejected", "reason": "community_cdn_handoff_invalid", "stage_job_id": stage_id}
        release = publish_scheduled_candidate(jobs, key, message, active["parent"], native)
        if release["state"] in {"live_verified", "blocked"}:
            state = {**active, "state": release["state"], "release_job_id": release["job_id"]}
            status = self.checkpoint(state, stage_job_id=stage_id, release_job_id=release["job_id"], reason=release["reason"])
            if release["state"] == "live_verified":
                self.remove_runtime(active)
            path.unlink(missing_ok=True)
            return status
        return self.status()


def main(action, stage_id):
    import webr_owned_projection_server as projection

    worker = CommunityWorker(projection)
    if action in {"community-tick", "community-drain"}:
        if stage_id is not None or os.geteuid() != 0 or projection.socket.gethostname().split('.')[0].lower() != "server-web":
            raise SystemExit("Protected Server-web runner required")
        fd = os.open(projection.ROOT / "worker.lock", os.O_RDWR | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb+") as lock:
            metadata = os.fstat(lock.fileno())
            if metadata.st_uid != 0 or not stat.S_ISREG(metadata.st_mode) or metadata.st_mode & 0o022:
                raise SystemExit("Protected worker lock integrity check failed")
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                result = worker.run(datetime.now(timezone.utc), schedule=action == "community-tick")
            except (Blocked, projection.Hold, OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as error:
                result = {"state": "deferred", "reason": str(error) if isinstance(error, (Blocked, projection.Hold))
                          else type(error).__name__}
                if isinstance(error, projection.Hold) and error.native_diagnostic:
                    result["native_diagnostic"] = error.native_diagnostic
    else:
        if os.geteuid() != projection.REQUESTER:
            raise SystemExit("Projection requester identity differs")
        raw = sys.stdin.buffer.read(MAX_HANDOFF + 1) if action == "community-submit" else None
        result = worker.exchange(action, stage_id, raw)
    print(json.dumps(result, sort_keys=True), flush=True)
