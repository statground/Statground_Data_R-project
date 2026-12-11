"""Read the restored Community slice through the held publisher's exact row rules."""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

from webr_community_internal_audit import (
    ACTIVE_COMMUNITY_LEASE_SQL,
    AuditError,
    check_active_lease_counts,
    endpoint_configs,
    held_owner_inputs,
    pinned_sql_module,
    runtime,
)


LOADER_SHA256 = "415483e42048ead37657a96f8f16d2d712b318cd5db2ca90b2c06220540fad73"
EXPECTED_DIGEST_IDENTITIES = "7b233e7281cb3848fb03096b9595ef4bd96e0fa6834c578ff80b08206ea509ca"
NOTEBOOK_SHARES = {
    "e8ee07fa-f532-4ce6-861f-a65953b2fe8c",
    "b7541821-b32c-4f6f-ab96-9578e7a54360",
    "a2869f98-0239-41a1-a8a8-ba4308ba4cdd",
}


def pinned_loader(path, publisher):
    if hashlib.sha256(path.read_bytes()).hexdigest() != LOADER_SHA256:
        raise AuditError("recovery audit requires the exact SQL-owner loader")
    sys.modules["webr_community_generation_publisher"] = publisher
    spec = importlib.util.spec_from_file_location("webr_pinned_loader_sql", path)
    if spec is None or spec.loader is None:
        raise AuditError("the pinned SQL loader could not be imported")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def restored_source_sql(source):
    start = "    source_rows AS\n    (\n"
    source_notebook = "        SELECT\n            'notebook',"
    prefix, branches = source.split(start)
    _, restored = branches.split(source_notebook)
    _, notebook_from = restored.split("          FROM webr_webr.v_d1_notebook AS n", 1)
    # UNION uses names from the first branch. Preserve the article branch's
    # aliases on the equivalent notebook expressions when omitting that branch.
    notebook_select = """
        SELECT
            'notebook' AS source,
            toString(n.uuid) AS uuid,
            if(isNull(n.uuid_user), '', toString(n.uuid_user)) AS user_uuid,
            '' AS source_user_nickname,
            '' AS source_user_role,
            'Web-R Notebook' AS category,
            '' AS category_uuid,
            'notebook' AS category_url,
            '' AS category_url_sub,
            '' AS source_type,
            if(isNull(n.uuid_share), toString(n.uuid), toString(n.uuid_share)) AS source_id,
            '' AS source_name,
            '' AS platform,
            coalesce(nullIf(n.title, ''), '제목 없음') AS title,
            coalesce(n.description, '') AS content,
            '' AS file_url,
            '' AS file_name,
            toUInt8(if(ifNull(n.created_at, epoch) >= as_of_kst - toIntervalDay(7), 1, 0)) AS is_new,
            toUInt8(0) AS is_secret,
            ifNull(n.created_at, epoch) AS created_at,
            n.updated_at AS updated_at,
            toUInt64(0) AS cnt_read,
            toUInt64(0) AS cnt_comment,
            concat('/webr/notebook/view/', if(isNull(n.uuid_share), toString(n.uuid), toString(n.uuid_share)), '/') AS url,
            '' AS youtube_thumbnail,
            '' AS youtube_url,
            CAST(NULL AS Nullable(DateTime64(3, 'Asia/Seoul'))) AS youtube_publish_date,
            toUInt64(0) AS youtube_views,
            toInt64(0) AS sort_priority,
            toUInt8(coalesce(n.active, 0)) AS article_active,
            'ko' AS language_code,
            ifNull(n.created_at, epoch) AS sort_created_at,
            ifNull(n.created_at, epoch) AS sort_youtube_at,
            toUInt64(0) AS sort_hot
          FROM webr_webr.v_d1_notebook AS n"""
    article_select = branches.split("          FROM webr_board.v_article", 1)[0]
    aliases = r" AS ([a-z_]+)(?:,|$)"
    if re.findall(aliases, article_select, re.M) != re.findall(aliases, notebook_select, re.M)[:-1]:
        raise AuditError("the scoped projection column aliases differ from the pinned loader")
    sql = prefix + start + notebook_select + notebook_from
    limits = {
        "WHERE coalesce(n.active, 0) = 1 AND coalesce(n.share, 0) = 1":
            "AND toString(n.uuid_share) IN (" + ", ".join(f"'{key}'" for key in sorted(NOTEBOOK_SHARES)) + ")",
        "WHERE notEmpty(d.summary)":
            "AND d.digest_date BETWEEN toDate('2026-11-23') AND toDate('2026-12-11')",
        "max_execution_time_leaf = 180, max_execution_time = 180": None,
    }
    for predicate, restriction in limits.items():
        if sql.count(predicate) != 1:
            raise AuditError("the pinned loader source predicate differs")
        replacement = predicate + " " + restriction if restriction else "max_execution_time_leaf = 12, max_execution_time = 12"
        sql = sql.replace(predicate, replacement)
    return sql


def read_only_client(publisher, binary, endpoints, full_source=None):
    class ReadOnlyClient(publisher.Client):
        def _run(self, endpoint, args, stdin=None):
            if stdin is not None or "--query" not in args:
                raise AuditError("native recovery audit accepts only read queries")
            statement = args[args.index("--query") + 1]
            if not statement.lstrip().startswith(("SELECT", "WITH")) or ";" in statement:
                raise AuditError("native recovery audit rejected a non-SELECT statement")
            timeout = min(float(publisher.CLIENT_TIMEOUT_SECONDS), self.operation_deadline_monotonic - time.monotonic())
            if timeout <= 0:
                raise AuditError("the bounded source observation expired")
            settings = ["--readonly=2", "--max_threads=2"]
            if statement != full_source:
                settings.append("--max_execution_time=12")
            command = [
                str(self.binary), "--config-file", str(self.endpoints[endpoint].config), "--disable_suggestion",
                *settings, *args,
            ]
            try:
                result = subprocess.run(command, text=True, capture_output=True, timeout=timeout, check=False)
            except subprocess.TimeoutExpired:
                raise AuditError(f"bounded native query timed out on {endpoint}") from None
            if result.returncode == 0:
                return result.stdout
            code = re.search(r"Code:\s*(\d{1,4})\.", result.stderr)
            kind = re.search(r"\(([A-Z][A-Z0-9_]{1,60})\)(?:\s|$)", result.stderr)
            if "source_rows AS" in statement:
                phase = "full_source" if statement == full_source else "restored_source"
            elif "endpoint_hostname" in statement and "system.disks" in statement:
                phase = "publication_target_pressure"
            elif "dim_userinfo" in statement:
                phase = "userinfo_completion"
            elif "active_count" in statement:
                phase = "publication_lease"
            elif "AS now" in statement:
                phase = "database_clock"
            else:
                phase = "serving_authority"
            reason = {
                "status": "blocked", "endpoint": endpoint, "phase": phase,
                "client_exit": result.returncode, "clickhouse_code": int(code[1]) if code else None,
                "clickhouse_error": kind[1] if kind else "UNCLASSIFIED",
            }
            raise AuditError(json.dumps(reason, sort_keys=True))


    return ReadOnlyClient(binary, endpoints)


def restored_projection(loader, loader_module, publisher_module, client, endpoints):
    publisher = loader.publisher
    sql = restored_source_sql(loader_module.SOURCE_SQL)
    state = publisher.latest_state()
    if not state.generation_id or not state.complete:
        raise AuditError("recovery audit needs the original complete serving generation")
    if check_active_lease_counts(publisher.all_queries(ACTIVE_COMMUNITY_LEASE_SQL)):
        raise AuditError("recovery audit observed an active publication lease")
    dimension = loader.dimension()
    inputs = {"as_of": publisher_module.format_time(publisher.database_now()), "userinfo_batch": dimension.refresh_batch}
    captures = []
    for endpoint in endpoints:
        recovered = loader_module.normalize_source_rows(client.query(endpoint.name, sql, inputs))
        captures.append(recovered)
    if any(rows != captures[0] for rows in captures[1:]):
        raise AuditError("the recovered source slice differs across the four endpoints")
    if publisher.latest_state() != state:
        raise AuditError("serving authority changed during recovery observation")
    return captures[0], state.published_at[:10]


def readback(binary, sql_directory):
    configs, _ = held_owner_inputs()
    publisher_module = pinned_sql_module(sql_directory / "webr_community_generation_publisher.py")
    loader_module = pinned_loader(sql_directory / "webr_community_generation_loader.py", publisher_module)
    with tempfile.TemporaryDirectory(prefix="webr-recovered-read.", dir=os.environ["RUNNER_TEMP"]) as private:
        root = Path(private)
        for endpoint, xml in configs.items():
            runtime.write_owner_only(root / f"{endpoint}.xml", xml.encode())
        configs = endpoint_configs([f"{endpoint}={root / (endpoint + '.xml')}" for endpoint in configs])
        endpoints = publisher_module.parse_endpoints([f"{endpoint}={path}" for endpoint, path in configs.items()])
        client = read_only_client(publisher_module, binary, endpoints)
        client.set_operation_deadline(time.monotonic() + 75)
        loader = loader_module.Loader(client, endpoints)
        try:
            recovered, held_day = restored_projection(loader, loader_module, publisher_module, client, endpoints)
            breakdown = loader_module.candidate_public_breakdown(
                SimpleNamespace(rows=[{**row, "tombstone": 0} for row in recovered], secret_exclusions=None)
            )
            summary = breakdown["by_source"]
        except publisher_module.PublishError as error:
            if "clickhouse-client" in str(error):
                raise AuditError("one bounded native source or authority SELECT failed") from None
            raise AuditError(str(error)) from None
    digests = [row["uuid"] for row in recovered if row["source"] == "rcommunity"]
    notebooks = {row["url"] for row in recovered if row["source"] == "notebook"}
    digest_ids = hashlib.sha256("\n".join(sorted(digests)).encode()).hexdigest()
    expected_notebooks = {f"/webr/notebook/view/{share}/" for share in NOTEBOOK_SHARES}
    proof = {
        "status": "held_recovered_source_readback",
        "held_day": held_day,
        "native_endpoints": len(endpoints),
        "rcommunity": summary.get("rcommunity", {}),
        "notebook": summary.get("notebook", {}),
        "digest_id_set_matches": digest_ids == EXPECTED_DIGEST_IDENTITIES,
        "recovered_notebook_paths_match": notebooks == expected_notebooks,
        "user_blocked": breakdown["counts"]["user_blocked"],
        "user_inactive": breakdown["counts"]["user_inactive"],
        "publication_ready": False,
    }
    print(json.dumps(proof, sort_keys=True))
    return bool(
        proof["digest_id_set_matches"] and proof["recovered_notebook_paths_match"]
        and proof["rcommunity"].get("visible") == 83 and proof["notebook"].get("visible") == 3
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client", type=Path, required=True)
    parser.add_argument("--sql-directory", type=Path, required=True)
    options = parser.parse_args()
    try:
        raise SystemExit(0 if readback(options.client, options.sql_directory) else 2)
    except (AuditError, OSError, ValueError, KeyError) as error:
        detail = str(error) if isinstance(error, AuditError) else "invalid bounded source input"
        print(detail if detail.startswith("{") else json.dumps({"status": "blocked", "reason": detail}))
        raise SystemExit(2) from None
