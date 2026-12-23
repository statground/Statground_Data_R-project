"""Move owner ingress requests into TEST and report read-only TEST checkpoints."""

import argparse
import json
from pathlib import Path
import shlex
import subprocess
import sys
from urllib.error import URLError
from urllib.request import Request, urlopen

from owned_publication import (DOT_JOBS, DOT_PATH, HEX, PUBLIC_REASON, STATES, Jobs, canonical,
                               digest, matches, normalize, private_path, strict_json)

BATCH = 12
MAX_MESSAGE = 256 * 1024


def checked_summary(value, job_id):
    if value.get("job_id") != job_id or value.get("checkpoint") not in STATES or value.get("state") not in (
            *STATES, "failed", "blocked"):
        raise ValueError("invalid TEST job status")
    reason = value.get("reason")
    return {"state": value["state"], "checkpoint": value["checkpoint"],
            "reason": reason if matches(PUBLIC_REASON, reason) else None,
            "receipt_available": value.get("receipt_available") is True}


def relay_request(job_id, request, submit):
    if not matches(HEX, job_id) or digest(canonical(request)) != job_id:
        raise ValueError("invalid ingress request identity")
    if request["job_type"] not in DOT_JOBS.get(request["app"], ()):
        raise ValueError("job not eligible for Dot TEST")
    body = normalize({**request, "idempotency_key": "ingress:" + job_id})
    return checked_summary(submit(body), job_id)


def read_json(path):
    return strict_json(private_path(path).read_bytes())


def owner_command(ssh, source, bindings, action, payload=None):
    command = shlex.join(["/usr/bin/python3", "-EsB", str(source), action, "--bindings", str(bindings)])
    result = subprocess.run([*ssh, command], input=canonical(payload) if payload is not None else None,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=20, check=True)
    if len(result.stdout) > MAX_MESSAGE:
        raise ValueError("invalid owner status response")
    return strict_json(result.stdout)


def mirror(config, tokens):
    origin = "http://127.0.0.1:19081"
    def remote(action, rows=None):
        return owner_command(config["ssh"], config["source"], config["bindings"], action, rows)

    def submit(body):
        app = body["app"]
        request = Request(origin + f"{DOT_PATH}/{app}/jobs", data=canonical(body),
                          headers={"Authorization": "Bearer " + tokens[app]["submit"],
                                   "Content-Type": "application/json"})
        with urlopen(request, timeout=8) as response:
            return strict_json(response.read(32 * 1024))

    updates = []
    deferred = 0
    for app, job_id, request in remote("export"):
        try:
            summary = relay_request(job_id, request, submit)
        except (ValueError, URLError, TimeoutError):
            # Keep the authoritative submission in the ingress store if TEST is unavailable.
            deferred += 1
            summary = {"state": "queued", "checkpoint": "queued", "reason": "test_intake_unavailable",
                       "receipt_available": False}
        updates.append([app, job_id, summary])
    if updates:
        remote("observe", updates)
    return {"observed": len(updates) - deferred, "deferred": deferred}


def observe(stores, updates):
    if not isinstance(updates, list) or len(updates) > BATCH * len(DOT_JOBS):
        raise ValueError("invalid TEST status batch")
    for app, job_id, summary in updates:
        if app not in stores or not matches(HEX, job_id):
            raise ValueError("unknown ingress job")
        store = stores[app]
        row = store.get(job_id)
        if not row or row["request"]["app"] != app:
            raise ValueError("unknown ingress job")
        store.record_dot_test_status(job_id, checked_summary({**summary, "job_id": job_id}, job_id))
    return {"observed": len(updates)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("export", "observe", "mirror"))
    parser.add_argument("--bindings", type=Path)
    parser.add_argument("--remote", type=Path)
    parser.add_argument("--test-credentials", type=Path)
    args = parser.parse_args()
    if args.action == "mirror":
        result = mirror(read_json(args.remote), read_json(args.test_credentials))
    else:
        stores = {app: Jobs(path) for app, path in read_json(args.bindings).items() if app in DOT_JOBS}
        if args.action == "export":
            result = [[app, job_id, request] for app, store in stores.items()
                      for job_id, request in store.dot_relay_batch(app, BATCH)]
        else:
            raw = sys.stdin.buffer.read(MAX_MESSAGE + 1)
            if len(raw) > MAX_MESSAGE:
                raise ValueError("invalid TEST status batch")
            result = observe(stores, strict_json(raw))
    print(json.dumps(result, separators=(",", ":"), ensure_ascii=False))


if __name__ == "__main__":
    main()
