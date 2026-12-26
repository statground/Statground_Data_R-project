"""Owner-pinned shopping evidence. No provider, DB, file selection or process control."""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from agent_jobs import Busy, now, operation_key
from owned_publication import canonical
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

Count = Annotated[int, Field(ge=0, le=1_000_000_000)]
Digest = Annotated[str, Field(pattern="^[a-f0-9]{64}$")]
Job = Literal["adpick.catalog", "gmarket.enrich"]
VERIFY = "shopping.verify"
KST = timezone(timedelta(hours=9))


class Closed(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)


class Mall(Closed):
    code: str = Field(pattern="^[A-Za-z0-9_-]{1,80}$")
    name: str = Field(max_length=100, pattern=r"^[^:/@\\\x00-\x1f]*$")
    state: Literal["active", "ended", "paused", "unknown"]
    at: AwareDatetime
    classification: Literal["A", "B", "C", "D", "E", "F"] = Field(alias="class")
    basis: Literal[
        "inactive_or_unknown",
        "restricted",
        "catalog",
        "search",
        "curated",
        "directory_only",
        "sample_only",
        "targeted",
    ]
    directory: bool
    samples: Count
    targeted: Literal["unknown", "pending", "searched", "not_in_current_directory", "unverified_response"]
    targeted_offers: int | None = Field(ge=0, le=20)
    search_supported: bool | None
    contract: Literal["blocked", "catalog", "biz", "direct", "curated", "search", "other"]
    stored: Count | None
    last_success: AwareDatetime | None
    last_validated: AwareDatetime | None

    @model_validator(mode="after")
    def consistent(self):
        if (
            (self.targeted == "searched") != (self.targeted_offers is not None)
            or (self.state != "active" and self.classification != "F")
            or (self.classification in ("E", "F") and self.contract != "blocked")
            or any(t and t > self.at for t in (self.last_success, self.last_validated))
            or self.at > datetime.now(timezone.utc)
        ):
            raise ValueError("Inconsistent mall observation")
        return self


class Query(Closed):
    category: Literal[
        "stays", "flights", "experiences", "packages", "design", "development", "marketing", "writing"
    ]
    returned: int = Field(ge=0, le=20)
    new: Count
    duplicates: Count
    invalid: Count
    excluded: Count


class Inventory(Closed):
    version: Literal["shopping.inventory.v1"] = Field(alias="schema")
    observed_at: AwareDatetime
    planned: int = Field(ge=0, le=240)
    complete: bool
    reported_publication: bool
    queries: list[Query] = Field(max_length=240)
    malls: list[Mall] = Field(min_length=1, max_length=1000)

    @model_validator(mode="after")
    def consistent(self):
        if (
            self.observed_at > datetime.now(timezone.utc)
            or len(self.queries) > self.planned
            or self.complete
            and len(self.queries) != self.planned
            or len({m.code for m in self.malls}) != len(self.malls)
            or any(q.returned != q.new + q.duplicates + q.invalid + q.excluded for q in self.queries)
            or sum(m.samples for m in self.malls) > sum(q.returned for q in self.queries)
        ):
            raise ValueError("Invalid inventory coverage")
        return self


class LoadObservation(Closed):
    """Existing receipt only. A process exit is never an ingestion acknowledgement."""

    job: Job
    mode: Literal["catalog", "crawl", "detail"]
    observed_at: AwareDatetime
    proof_sha256: Digest
    run: str = Field(pattern="^[1-9][0-9]{0,19}$")
    received: bool | None
    outbox_pending: Count | None
    inserted: Count | None
    verified: bool | None
    aggregated: bool | None
    public_readback: bool | None
    reason: Literal["load_unconfirmed", "receipt_missing", "pressure", "partial", "verified", "unknown"]

    @model_validator(mode="after")
    def consistent(self):
        if (
            (self.job == "adpick.catalog") != (self.mode == "catalog")
            or self.observed_at > datetime.now(timezone.utc)
            or (self.verified and (not self.received or not self.inserted or self.outbox_pending != 0))
            or (self.aggregated and not self.verified)
            or (self.public_readback and not self.aggregated)
            or (self.reason == "verified" and not self.verified)
        ):
            raise ValueError("Unverified shopping stage")
        return self


class Receipt(Closed):
    version: Literal["shopping.fixture-receipt.v1"] = Field(alias="schema")
    job: Job
    mode: Literal["catalog", "crawl", "detail"]
    slot: AwareDatetime
    run_id: str = Field(pattern="^[a-f0-9]{8}-[a-f0-9]{4}-7[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$")
    input_sha256: Digest
    raw_received: bool
    outbox: bool
    load_attempted: bool
    load_verified: bool
    aggregated: bool
    public: Literal[False]
    rows: int = Field(ge=1, le=1000)
    duplicates: Count
    matches: Count
    uncertain: Count
    reason: Literal[
        "", "load_unknown", "load_pending", "received", "readback_failed", "aggregation_failed", "retry_limit"
    ]
    batch_sha256: Digest
    readback_sha256: Digest | Literal[""]
    observed_at: AwareDatetime

    def passes(self):
        slot = self.slot.astimezone(KST)
        allowed = {
            ("adpick.catalog", "catalog"): {"11:25"},
            ("gmarket.enrich", "crawl"): {"03:10", "09:10", "15:10", "21:10"},
            ("gmarket.enrich", "detail"): {"04:40"},
        }
        return all(
            (
                self.raw_received,
                self.outbox,
                self.load_attempted,
                self.load_verified,
                self.aggregated,
                self.readback_sha256 == self.batch_sha256,
                not self.reason,
                self.slot <= self.observed_at <= datetime.now(timezone.utc),
                not slot.second,
                not slot.microsecond,
                slot.strftime("%H:%M") in allowed.get((self.job, self.mode), set()),
                self.uncertain <= self.rows,
                self.matches * 2 <= self.rows,
                self.rows + self.duplicates <= 1000,
            )
        )


class IndexedLoad(LoadObservation):
    job_id: Digest


class InventoryPage(Closed):
    version: Literal["shopping.inventory.v1"] = Field(alias="schema")
    observed_at: AwareDatetime
    planned: int = Field(ge=0, le=240)
    complete: bool
    reported_publication: bool
    queries: list[Query] = Field(max_length=240)
    malls: list[Mall] = Field(max_length=50)
    page: int = Field(ge=1, le=20)
    more: bool
    total_observed: int = Field(ge=1, le=1000)
    deliveries: list[IndexedLoad] = Field(max_length=3)
    revision: str = Field(pattern="^[a-f0-9]{40}$")


class Shopping(Closed):
    revision: str = Field(pattern="^[a-f0-9]{40}$")
    inventory: Inventory
    deliveries: list[LoadObservation] = Field(max_length=3)
    fixture: Receipt | None = None

    @model_validator(mode="after")
    def one_per_mode(self):
        if len({d.mode for d in self.deliveries}) != len(self.deliveries):
            raise ValueError("Ambiguous shopping receipt")
        return self

    def delivery_id(self, d):
        return operation_key(d.job, d.mode, d.run, d.proof_sha256, "recorded", self.revision)

    def recorded(self, job_id, detail=False):
        for item in self.deliveries:
            if self.delivery_id(item) != job_id:
                continue
            d = item.model_dump(mode="json")
            result = {
                "service": "statground",
                "job_id": job_id,
                "state": "recorded",
                "checkpoint": "load_verified" if item.verified else "load_unconfirmed",
                "submitted": False,
                "reason": item.reason,
                "observed_at": d["observed_at"],
            }
            if detail:
                result.update(
                    execution="recorded", verification="passed" if item.verified else "unconfirmed", delivery=d
                )
            return result
        return None

    def page(self, index):
        rows = self.inventory.malls
        data = self.inventory.model_dump(mode="json", by_alias=True, exclude={"malls"})
        data.update(
            total_observed=len(rows),
            page=index,
            more=index * 50 < len(rows),
            malls=[m.model_dump(mode="json", by_alias=True) for m in rows[(index - 1) * 50 : index * 50]],
            deliveries=[{**d.model_dump(mode="json"), "job_id": self.delivery_id(d)} for d in self.deliveries],
            revision=self.revision,
        )
        return data

    def job_id(self):
        if self.fixture is None:
            return None
        proof = self.fixture.model_dump(mode="json", by_alias=True)
        return operation_key(
            VERIFY,
            "fixture",
            proof["slot"],
            hashlib.sha256(canonical(proof)).hexdigest(),
            "isolated",
            self.revision,
        )

    def request(self, journal, actor=None, detail=False):
        job_id = self.job_id()
        resource = "statground:shopping:fixture"
        if actor:
            journal.record_actor(job_id, actor)
            try:
                with journal.guard(resource):
                    if not journal.get(job_id):
                        passed = self.fixture.passes()
                        journal.save(
                            job_id,
                            resource,
                            {
                                "state": "test_verified" if passed else "failed",
                                "observed_at": now(),
                                "checkpoint": "fixture_receipt_checked",
                                "reason": "" if passed else "verification_failed",
                                "submitted_by": actor,
                                "revision": self.revision,
                            },
                        )
            except Busy:
                return {"job_id": job_id, "state": "blocked", "reason": "resource_busy"}
        row = journal.get(job_id)
        if not row:
            return {"state": "unknown", "job_id": job_id}
        result = {k: row[k] for k in ("state", "checkpoint", "observed_at", "reason")}
        result.update(service="statground", job_id=job_id, submitted=bool(actor), one_off_test_only=True)
        if detail:
            result.update(
                execution="fixture_receipt_checked",
                verification="passed" if row["state"] == "test_verified" else "failed",
                fixture=self.fixture.model_dump(mode="json", by_alias=True),
            )
        return result


def load_shopping(config):
    if config is None:
        return None
    if (
        set(config) != {"sha256", "payload"}
        or hashlib.sha256(canonical(config["payload"])).hexdigest() != config["sha256"]
    ):
        raise ValueError("Shopping evidence digest mismatch")
    return Shopping.model_validate_json(json.dumps(config["payload"]))
