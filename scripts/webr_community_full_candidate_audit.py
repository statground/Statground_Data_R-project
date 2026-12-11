"""Run only the pinned Web-R loader's full candidate read under the publication hold."""

import argparse
import json
import os
import re
from pathlib import Path
import tempfile
import time

from clickhouse_pressure_gate import evaluate, fetch_snapshot, load_targets, load_thresholds
from webr_community_internal_audit import (
    ACTIVE_COMMUNITY_LEASE_SQL,
    AuditError,
    PUBLISHER_WORKFLOW,
    check_active_lease_counts,
    endpoint_configs,
    held_owner_inputs,
    pinned_sql_module,
    runtime,
)
from webr_community_recovered_publication_audit import pinned_loader, read_only_client


def publication_pressure_env(contents, credentials):
    boundary = "      - name: Gate exact community publication write targets\n"
    marker = "          CLICKHOUSE_PRESSURE_GATE_TARGETS: >-\n"
    if contents.count(boundary) != 1:
        raise AuditError("held publication pressure step differs")
    scope = contents.split(boundary, 1)[1].split("\n      - name:", 1)[0]
    targets = scope.split(marker, 1)[1].split("\n        run:", 1)[0]
    env = {
        key: credentials[key]
        for key in ("CH_HOST", "CH_PORT", "CH_USER", "CH_PASSWORD", "CH_SECURE")
    }
    setting = r'^  (CLICKHOUSE_DIRECT_ENDPOINT_HOSTNAME|CLICKHOUSE_PRESSURE_GATE_[A-Z_]+): \"?([a-z0-9.-]+)\"?$'
    env.update(dict(re.findall(setting, contents, flags=re.M)))
    env["CLICKHOUSE_PRESSURE_GATE_TARGETS"] = "".join(target.strip() for target in targets.splitlines())
    if len(load_targets(env)) != 6 or not env.get("CLICKHOUSE_DIRECT_ENDPOINT_HOSTNAME"):
        raise AuditError("held publication pressure targets or endpoint differ")
    return env


def pressure_guard(env):
    try:
        row = fetch_snapshot(env)
        reasons = evaluate(row, load_thresholds(env))
    except (ValueError, RuntimeError) as error:
        raise AuditError(json.dumps({"status": "blocked", "phase": "original_http_pressure_gate", "reason": str(error)})) from None
    if reasons:
        raise AuditError(json.dumps({"status": "blocked", "phase": "original_http_pressure_gate", "reasons": reasons}))
    return {
        "endpoint": row["endpoint_hostname"],
        "replica_targets": int(row["replica_target_count"]),
        "local_targets": int(row["local_target_count"]),
        "iowait_normalized": row["iowait_normalized"],
    }


def audit(client, endpoints, loader_module, publisher_module, pressure_env):
    loader = loader_module.Loader(client, endpoints)
    publisher = loader.publisher
    before = publisher.latest_state()
    if not before.generation_id or not before.complete:
        raise AuditError("the held publication has no complete serving generation")
    if check_active_lease_counts(publisher.all_queries(ACTIVE_COMMUNITY_LEASE_SQL)):
        raise AuditError("an active publication lease prevented the full candidate audit")
    pre_pressure = pressure_guard(pressure_env)
    print(json.dumps({"status": "full_candidate_read_admitted", "pressure": pre_pressure}, sort_keys=True), flush=True)

    generation = publisher_module.format_time(publisher.database_now())
    candidate = loader.candidate(generation)
    breakdown = loader_module.candidate_public_breakdown(candidate)

    if publisher.latest_state() != before or candidate.previous_generation != before.generation_id:
        raise AuditError("held serving authority changed across full candidate read")
    if check_active_lease_counts(publisher.all_queries(ACTIVE_COMMUNITY_LEASE_SQL)):
        raise AuditError("a publication lease appeared during the full candidate read")
    pressure_guard(pressure_env)
    return {
        "status": "held_full_candidate_preflight_pass",
        "held_day": before.published_at[:10],
        "native_endpoint_count": len(endpoints),
        "candidate_rows": len(candidate.rows),
        "public_rows": breakdown["counts"]["visible"],
        "cdn_visible_rows": breakdown["counts"]["cdn_visible"],
        "rcommunity": breakdown["by_source"].get("rcommunity", {}),
        "notebook": breakdown["by_source"].get("notebook", {}),
        "tombstones": breakdown["counts"]["tombstone"],
        "candidate_source_sha256": candidate.source_sha256,
        "publication_ready": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client", type=Path, required=True)
    parser.add_argument("--sql-directory", type=Path, required=True)
    args = parser.parse_args()
    configs, _ = held_owner_inputs()
    pressure_env = publication_pressure_env(Path(PUBLISHER_WORKFLOW).read_text(encoding="utf-8"), os.environ)
    publisher = pinned_sql_module(args.sql_directory / "webr_community_generation_publisher.py")
    loader = pinned_loader(args.sql_directory / "webr_community_generation_loader.py", publisher)
    with tempfile.TemporaryDirectory(prefix="webr-full-candidate-read.", dir=os.environ["RUNNER_TEMP"]) as private:
        root = Path(private)
        for endpoint, xml in configs.items():
            runtime.write_owner_only(root / f"{endpoint}.xml", xml.encode())
        configs = endpoint_configs([f"{endpoint}={root / (endpoint + '.xml')}" for endpoint in configs])
        endpoints = publisher.parse_endpoints([f"{endpoint}={path}" for endpoint, path in configs.items()])
        client = read_only_client(publisher, args.client, endpoints, full_source=loader.SOURCE_SQL)
        client.set_operation_deadline(time.monotonic() + 240)
        try:
            result = audit(client, endpoints, loader, publisher, pressure_env)
        except publisher.PublishError as error:
            raise AuditError(str(error)) from None
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (AuditError, ValueError, KeyError, OSError) as error:
        reason = str(error) if isinstance(error, AuditError) else "the full candidate audit input or metrics could not be verified"
        print(reason if reason.startswith("{") else json.dumps({"status": "blocked", "reason": reason}))
        raise SystemExit(2) from None
