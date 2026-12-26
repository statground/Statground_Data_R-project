"""Optional owner-loaded, read-only projection for the existing MCP status and result tools."""

import re
from uuid import UUID

from agent_jobs import registry


class Projection:
    def __init__(self, rows):
        self._rows = {}
        jobs = registry({})
        for row in rows:
            key, kind, state = row["job_id"], row["job_type"], row["state"]
            if (
                kind not in {"r.cdn", "r.publish", "admin.snapshot"}
                or jobs[kind]["enabled"]
                or row["environment"] != "isolated"
                or row["schedule"] != "paused"
                or row["published"] is not False
                or row["production"] is not False
                or state
                not in {"candidate", "simulated", "reconcile_required", "confirmed_unchanged", "rolled_back"}
                or not re.fullmatch("[0-9a-f]{64}", key)
                or UUID(row["execution_id"]).version != 7
                or key in self._rows
                or len(self._rows) >= 100
            ):
                raise ValueError("invalid offline projection")
            self._rows[key] = dict(
                job_id=key,
                job_type=kind,
                service="webr",
                mode="fixture",
                state=state,
                execution_id=row["execution_id"],
                checkpoint="isolated_" + state,
            )

    def read(self, job_id, *, detail, permitted):
        if not permitted("webr", "read") or (detail and not permitted("webr", "evidence")):
            return None
        row = self._rows.get(job_id)
        if row:
            if detail:
                return dict(row, execution="isolated_only", verification="unconfirmed")
            return dict(row)
        return None
