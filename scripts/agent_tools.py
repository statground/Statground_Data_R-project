"""Authenticated MCP surface for fixed, nonpublishing service jobs."""

import asyncio
import json
import logging
import sqlite3
from datetime import datetime, timezone
from typing import Annotated, Any, Literal

from agent_jobs import outcomes, snapshot
from collection_jobs import MODES, Collections
from jsonschema import Draft202012Validator
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter
from reader_oauth import READER
from shopping_jobs import VERIFY, InventoryPage, LoadObservation, Receipt, load_shopping
from typing_extensions import Required, TypedDict

JobID = Annotated[str, Field(pattern="^[a-f0-9]{64}$")]
JobType = Annotated[str, Field(pattern="^[a-z][a-z0-9_.]{1,63}$")]
Revision = Annotated[str, Field(pattern="^[a-f0-9]{40}$")]
Selection = Annotated[
    list[Annotated[str, Field(pattern="^[a-z0-9][a-z0-9-]{0,159}$")]], Field(min_length=1, max_length=100)
]
Service = Literal["webr", "mirtype", "statground"]
Content = Literal["webr", "mirtype"]
READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)
WRITE = ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False)


class Status(TypedDict, total=False):
    job_type: JobType
    execution_id: str
    scheduled_at: str
    started_at: str
    ended_at: str
    mode: str
    revision: Revision
    source_digest: str
    state: Required[str]
    reason: str
    service: Service
    environment: Literal["test", "testgo"]
    job_id: JobID
    submitted: bool
    one_off_test_only: Literal[True]
    checkpoint: str
    http_status: int
    runtime_probe_http: Literal[200]
    observed_at: str


class Result(Status, total=False):
    metrics: dict[str, int]
    execution: str
    verification: Literal["passed", "failed", "unconfirmed"]
    evidence: Status | None
    editorial: dict[str, Any]
    fixture: Receipt
    delivery: LoadObservation


class Definition(TypedDict, total=False):
    environment: Literal["test", "testgo", "isolated"]
    modes: list[str]
    mode: str
    window: str
    scheduled_at: str
    revision: Revision
    timeout_seconds: int
    latest: Result
    inventory: dict[str, int]
    inventory_at: str
    job_id: JobID
    job_type: JobType
    service: str
    enabled: bool
    production: Literal[False]
    schedule: Literal["paused", "excluded"]
    can_submit: bool
    validator: str
    state: str
    reason: str


class Catalog(TypedDict):
    jobs: list[Definition]


class Pipeline(TypedDict, total=False):
    state: str
    reason: str
    pipelines: list[Definition]
    recent_runs: list[dict[str, Any]]
    summary: dict[str, int]


class Evidence(TypedDict, total=False):
    state: Required[str]
    service: Service
    reason: str
    check: str
    observations: list[dict[str, str]]
    shopping: InventoryPage
    collections: list[Result]
    editorial_test: Result


OUTPUTS = {
    "list_available_jobs": Catalog,
    "get_job_definition": Definition,
    "submit_job": Status,
    "get_job_status": Status,
    "get_job_result": Result,
    "submit_content": Status,
    "validate_content": Result,
    "get_pipeline_snapshot": Pipeline,
    "get_publication_status": Evidence,
    "check_service_health": Evidence,
    "get_data_freshness": Evidence,
    "check_cdn_contract": Evidence,
}
OUTPUT_SCHEMAS = {name: TypeAdapter(schema).json_schema() for name, schema in OUTPUTS.items()}


# Fixed positive list, independent of annotations or future tool additions.
READER_TOOLS = frozenset(
    {
        "list_available_jobs",
        "get_job_definition",
        "get_test_job",
        "get_job_status",
        "get_job_result",
        "validate_content",
        "get_publication_status",
        "check_service_health",
        "get_data_freshness",
        "check_cdn_contract",
    }
)


def reader_request():
    token = get_access_token()
    return token is not None and token.subject == READER


def recorded_status(gateway, service, *, result=False):
    """Never poll, run a validator, or advance a checkpoint for an observer."""
    case = gateway.cases[service]
    row = gateway.journal.get(case["job_id"])
    receipt = (row or {}).get("last_result")
    if not (
        receipt
        and receipt.get("service") == service
        and receipt.get("job_id") == case["job_id"]
        and receipt.get("environment") == case["request"]["target_environment"]
        and receipt.get("state") == row["state"]
        and row.get("observed_at")
    ):
        return {"service": service, "job_id": case["job_id"], "state": "unknown"}
    status = {
        key: receipt[key]
        for key in ("service", "job_id", "environment", "state", "checkpoint", "reason", "one_off_test_only")
        if key in receipt
    }
    status.update(submitted=False, observed_at=row["observed_at"])
    if result:
        evidence = {key: value for key, value in receipt.items() if key in Status.__annotations__}
        status.update(**outcomes(row), evidence=evidence)
    return status


class StrictMCP(FastMCP):
    """Reject extras and coercion before FastMCP parses arguments. Never echo inputs."""

    async def list_tools(self):
        tools = await super().list_tools()
        if reader_request():
            logging.getLogger("statground.reader").info("reader.tool_catalog")
            tools = [tool for tool in tools if tool.name in READER_TOOLS]
            for tool in tools:
                if tool.name in {"get_test_job", "get_job_status", "get_job_result", "validate_content"}:
                    tool.description = (
                        "Read a stored TEST checkpoint only. Missing evidence is unknown. No new check runs."
                    )
        for tool in tools:
            tool.inputSchema["additionalProperties"] = False
            if tool.name == "get_data_freshness" and not self.shopping_access():
                # Never narrow the SDK's shared schema for the next principal.
                fields = dict(tool.inputSchema["properties"])
                fields.pop("shopping_page", None)
                tool.inputSchema = {**tool.inputSchema, "properties": fields}
            if tool.name in OUTPUT_SCHEMAS:
                tool.outputSchema = OUTPUT_SCHEMAS[tool.name]
        return tools

    async def call_tool(self, name, arguments):
        tool = next((t for t in await self.list_tools() if t.name == name), None)
        if not tool or not Draft202012Validator(tool.inputSchema).is_valid(arguments):
            raise ToolError("invalid_request")
        try:
            return await super().call_tool(name, arguments)
        except ToolError:
            raise ToolError("request_unavailable") from None


class Observation(BaseModel):
    """Owner-supplied, timestamped evidence. Never fetch a caller-provided location."""

    model_config = ConfigDict(extra="forbid", strict=True)
    observed_at: AwareDatetime
    proof_sha256: str = Field(pattern="^[a-f0-9]{64}$")
    revision: str = Field(pattern="^[a-f0-9]{40}$")
    service: Service
    environment: Literal["test", "testgo", "production"]
    check: Literal["publication", "health", "freshness", "cdn"]
    verdict: Literal["pass", "fail", "unknown"]


def observations(records):
    result = {}
    for record in records:
        item = Observation.model_validate_json(record)
        key = (item.service, item.check, item.environment)
        allowed_test = "test" if item.service == "mirtype" else "testgo"
        if (
            key in result
            or item.observed_at > datetime.now(timezone.utc)
            or item.environment not in {allowed_test, "production"}
        ):
            raise ValueError("Invalid evidence")
        result[key] = item.model_dump(mode="json")
    return result


def runtime_observations(evidence, recorded, service, check, reader):
    """Overlay only stored service evidence. A missing bound row supersedes an older pass."""
    selected = {
        key: value
        for key, value in evidence.items()
        if key[:2] == (service, check) and (not reader or key[2] != "production")
    }
    # Jobs 13-16 only. Shopping targets production, never the external reader.
    if (
        recorded is None
        or (service, check)
        not in {
            ("webr", "health"),
            ("webr", "cdn"),
            ("mirtype", "health"),
            ("statground", "health"),
        }
        or (reader and service == "statground")
    ):
        return list(selected.values())
    try:
        updates = recorded(service, check, reader)
        if not isinstance(updates, dict) or len(updates) > 2:
            return []
        for key, item in updates.items():
            if not isinstance(key, tuple) or len(key) != 3 or key[:2] != (service, check):
                return []
            if (reader and key[2] == "production") or (service == "statground" and key[2] != "production"):
                return []
            selected.pop(key, None)
            if item is not None:
                validated = observations([json.dumps(item)])
                if key not in validated:
                    return []
                selected[key] = validated[key]
    except (KeyError, TypeError, ValueError, OSError, sqlite3.Error):
        return []
    return list(selected.values())


def caller(profiles):
    token = get_access_token()
    if not token:
        return None, {}
    return profiles.get((token.subject, token.client_id), (None, {}))


def install(server, gateway, profiles, evidence, shopping_config=None, collections=None):
    intake = collections or Collections(gateway.journal)
    shopping = load_shopping(shopping_config)

    def shopping_access():
        return (
            shopping is not None
            and not reader_request()
            and permitted("statground", "read")
            and permitted("statground", "evidence")
        )

    server.shopping_access = shopping_access
    fixture_id = shopping.job_id() if shopping else None
    if fixture_id:
        if VERIFY in gateway.jobs:
            raise ValueError("Duplicate shopping job")
        gateway.jobs[VERIFY] = {
            "job_type": VERIFY,
            "service": "statground",
            "job_id": fixture_id,
            "mode": "fixture",
            "environment": "isolated",
            "enabled": True,
            "production": False,
            "schedule": "paused",
            "validator": "isolated_fixture_receipt_only",
        }

    def permitted(service, action):
        return action in caller(profiles)[1].get(service, ())

    def blocked(reason="forbidden"):
        return {"state": "blocked", "reason": reason}

    def editorial(action="read"):
        token = get_access_token()
        if (
            token
            and (token.subject, token.client_id) in getattr(gateway, "editorial_clients", ())
            and permitted("statground", action)
        ):
            return gateway.editorial
        return None

    def visible(entry):
        if entry["job_type"] == VERIFY:
            return shopping_access()
        return permitted(entry["service"], "read") and (
            entry.get("validator") != "statground_editorial" or editorial() is not None
        )

    def definition(kind):
        entry = gateway.jobs.get(kind)
        if not entry or not visible(entry):
            return blocked("unavailable_job")
        if kind in MODES:
            entry = {**entry, "environment": "testgo", **intake.describe(kind, caller(profiles)[0])}
            if permitted("statground", "evidence"):
                if kind == "google_books.inbound":
                    entry.update(intake.readiness)
                latest = intake.latest(kind)
                if latest:
                    entry["latest"] = latest
        return {**entry, "can_submit": entry["enabled"] and permitted(entry["service"], "submit")}

    def resolve(job_id):
        return next((s for s, c in gateway.cases.items() if c["job_id"] == job_id and permitted(s, "read")), None)

    async def submit(kind):
        job = definition(kind)
        if not job.get("enabled"):
            return blocked(job.get("schedule", "unavailable_job"))
        if job.get("validator") == "statground_editorial":
            owner = editorial("submit")
            if reader_request() or not job["can_submit"] or not owner:
                return blocked()
            return await asyncio.to_thread(owner.submit, caller(profiles)[0])
        if not job["can_submit"]:
            return blocked()
        if kind == VERIFY:
            return shopping.request(gateway.journal, actor=caller(profiles)[0])
        if kind in MODES:
            return intake.submit(kind, caller(profiles)[0])
        return await gateway.request(job["service"], True, caller(profiles)[0])

    @server.tool(annotations=READ)
    def list_available_jobs() -> dict[str, Any]:
        """List scoped jobs including paused definitions and per-principal eligibility."""
        if reader_request():
            logging.getLogger("statground.reader").info("reader.job_catalog")
        return {"jobs": [definition(k) for k, entry in gateway.jobs.items() if visible(entry)]}

    @server.tool(annotations=READ)
    def get_job_definition(job_type: JobType) -> dict[str, Any]:
        """Read one registered job and its immutable TEST target."""
        return definition(job_type)

    @server.tool(annotations=WRITE)
    async def submit_job(job_type: JobType) -> dict[str, Any]:
        """Submit only the owner-selected TEST case. Use its job_id to poll."""
        return await submit(job_type)

    @server.tool(annotations=READ)
    async def get_job_status(job_id: JobID) -> dict[str, Any]:
        """Read the authoritative checkpoint for one scoped job."""
        if permitted("statground", "read"):
            recorded = intake.read(job_id, False)
            if recorded:
                return recorded
        if shopping_access() and (recorded := shopping.recorded(job_id)):
            return recorded
        if job_id == fixture_id and shopping_access():
            return shopping.request(gateway.journal)
        service = resolve(job_id)
        if not service:
            if (owner := editorial()) and (record := owner.read(job_id, False)):
                return record
            return blocked("unavailable_job")
        if reader_request():
            return recorded_status(gateway, service)
        return await gateway.request(service, False, caller(profiles)[0])

    @server.tool(annotations=READ)
    async def get_job_result(job_id: JobID) -> dict[str, Any]:
        """Read execution and verification separately. Missing evidence is unknown."""
        if permitted("statground", "read") and permitted("statground", "evidence"):
            recorded = intake.read(job_id, True)
            if recorded:
                return recorded
        if shopping_access() and (recorded := shopping.recorded(job_id, detail=True)):
            return recorded
        if job_id == fixture_id and shopping_access():
            return shopping.request(gateway.journal, detail=True)
        service = resolve(job_id)
        if not service:
            if (owner := editorial("evidence")) and (record := owner.read(job_id, True)):
                return record
            return blocked("unavailable_job")
        if reader_request():
            if not permitted(service, "evidence"):
                return blocked()
            return recorded_status(gateway, service, result=True)
        status = await get_job_status(job_id)
        row = gateway.journal.get(job_id)
        if not row or status["state"] in {"reconcile_required", "owner_request_failed"}:
            return status
        return dict(
            job_id=job_id,
            state=row["state"],
            **outcomes(row),
            evidence=row.get("last_result"),
            observed_at=row.get("observed_at"),
        )

    @server.tool(annotations=WRITE)
    async def submit_content(service: Content, commit_sha: Revision, content_ids: Selection) -> dict[str, Any]:
        """Submit the exact registered manuscript selection for TEST review only."""
        if service not in gateway.cases or not permitted(service, "submit"):
            return blocked()
        request = gateway.cases[service]["request"]
        if request["commit_sha"] != commit_sha or sorted(request["content_ids"]) != sorted(content_ids):
            return blocked("unregistered_selection")
        return await submit(request["job_type"])

    @server.tool(annotations=READ)
    async def validate_content(job_id: JobID) -> dict[str, Any]:
        """Read the existing TEST validator result for an admitted manuscript."""
        if (owner := editorial("evidence")) and (record := owner.read(job_id, True)):
            return record
        if resolve(job_id) not in {"webr", "mirtype"}:
            return blocked("unavailable_job")
        return await get_job_result(job_id)

    def observation(service, check):
        if not permitted(service, "read") or not permitted(service, "evidence"):
            return blocked()
        rows = runtime_observations(
            evidence,
            getattr(gateway, "recorded_runtime", None),
            service,
            check,
            reader_request(),
        )
        return {
            "service": service,
            "check": check,
            "state": "recorded" if rows else "unknown",
            "observations": rows,
        }

    @server.tool(annotations=READ)
    def get_publication_status(service: Service) -> dict[str, Any]:
        """Read dated public exposure evidence, independent of TEST job success."""
        result = observation(service, "publication")
        if service == "statground" and (owner := editorial("evidence")):
            # Keep historical publication observations separate from private TEST state.
            result["editorial_test"] = owner.read(owner.job_id, True)
        return result

    @server.tool(annotations=READ)
    def check_service_health(service: Service) -> dict[str, Any]:
        """Read the latest supplied service check per environment, without running probes."""
        return observation(service, "health")

    @server.tool(annotations=READ)
    def get_data_freshness(
        service: Service, shopping_page: Annotated[int, Field(ge=1, le=20)] = 1
    ) -> dict[str, Any]:
        """Read dated checks and optional Statground inventory pages of 50. No collection or DB query."""
        result = observation(service, "freshness")
        if service == "statground" and permitted(service, "read") and permitted(service, "evidence"):
            records = [record for kind in MODES if (record := intake.latest(kind))]
            if records:
                result["collections"] = records
        if service == "statground" and shopping_access():
            result["shopping"] = shopping.page(shopping_page)
        elif shopping_page != 1:
            return blocked()
        return result

    @server.tool(annotations=READ)
    def check_cdn_contract(service: Service) -> dict[str, Any]:
        """Read immutable CDN contract evidence without publishing or fetching assets."""
        return observation(service, "cdn")

    @server.tool(annotations=READ)
    def get_pipeline_snapshot() -> dict[str, Any]:
        """Return the bounded admin projection. Null timestamps and stages are unknown."""
        pipelines, runs = [], []
        for entry in gateway.jobs.values():
            service = entry["service"]
            if entry.get("validator") == "statground_editorial":
                if owner := editorial("snapshot"):
                    pipelines.append(entry)
                    runs.append(owner.read(owner.job_id, False))
                continue
            if not permitted(service, "snapshot") or not visible(entry):
                continue
            if entry["job_type"] == VERIFY:
                pipelines.append(definition(VERIFY))
                receipt = shopping.request(gateway.journal)
                if receipt["state"] != "unknown":
                    runs.append(receipt)
                continue
            if entry["job_type"] in MODES:
                definition_row = definition(entry["job_type"])
                pipelines.append(definition_row)
                if "latest" in definition_row:
                    runs.append(definition_row["latest"])
                continue
            pipelines.append(entry)
            if entry["enabled"]:
                case = gateway.cases[service]
                row = gateway.journal.get(case["job_id"])
                if row:
                    runs.append(snapshot(entry, case, row))
        if not pipelines:
            return blocked()
        return {"pipelines": pipelines, "recent_runs": runs, "summary": {"pipeline_count": len(pipelines)}}
