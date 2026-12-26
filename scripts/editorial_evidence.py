"""Closed Statground manuscript and owner evidence. No I/O, SQL or model calls."""

import json
import re
import unicodedata
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from html import escape
from typing import Annotated, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from owned_publication import canonical, digest

LANGUAGES = (
    "ko",
    "en",
    "ja",
    "zh-Hans",
    "zh-Hant",
    "es",
    "fr",
    "de",
    "pt-BR",
    "ru",
    "id",
    "vi",
    "th",
    "ms",
    "fil",
    "hi",
    "ar",
    "it",
    "nl",
    "pl",
    "sv",
    "tr",
    "uk",
)
TYPES = ("guide", "analysis", "shopping", "education", "public_data", "notice")
ID = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")]
SHA = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Locale = Annotated[str, Field(min_length=2, max_length=7)]
Label = Annotated[str, Field(min_length=1, max_length=180)]
Number = Annotated[str, Field(pattern=r"^-?(0|[1-9][0-9]{0,15})(\.[0-9]{1,16})?$")]
WORLD_BANK = "2a56fedb6c25018072a1d5b5b2801c5f0a1c9200083375c1cc1c9c0785bfcf40"
HOSTS = {
    "api.worldbank.org",
    "data.worldbank.org",
    "www.data.go.kr",
    "www.statground.net",
    "www.inflearn.com",
    "openlibrary.org",
    "books.google.com",
    "www.nl.go.kr",
    "www.kurly.com",
    "item.gmarket.co.kr",
    "source.example",
}


class Invalid(ValueError):
    """Only fixed codes may cross the tool boundary."""


def require(condition, reason):
    if not condition:
        raise Invalid(reason)


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    @field_validator("*")
    @classmethod
    def plain(cls, v):
        if isinstance(v, str):
            text = unicodedata.normalize("NFKC", v)
            if not text.strip() or re.search(r"[<>\\\x00-\x08\x0b-\x1f\x7f\u202a-\u202e\u2066-\u2069]", text):
                raise ValueError("text")
        return v


class Source(Record):
    kind: Literal["dataset", "document", "product", "book", "course", "reference", "notice"]
    title: Label
    provider: ID
    url: Annotated[str, Field(max_length=512)] | None
    language: Locale
    observed_at: str
    checked_at: str
    revision: ID
    license: Label
    rights: Literal["test", "redistributable", "unknown", "restricted"]
    status: Literal["verified", "unconfirmed", "unavailable", "withdrawn"]


class Entity(Record):
    kind: Literal["product", "book", "course"]
    canonical_id: ID
    source: ID
    # Exact provider identities, never inferred from title or interface language.
    edition: ID | None = None
    work: ID | None = None
    isbn: Annotated[str, Field(pattern=r"^([0-9]{13}|[0-9]{9}[0-9X])$")] | None = None
    language: Locale | None = None
    option: ID | None = None
    condition: ID | None = None
    shipping: ID | None = None


class Claim(Record):
    result_id: ID
    value: Number
    unit: Literal["records", "percent", "price", "constant-2015-USD"]
    currency: Literal["KRW", "USD"] | None
    start: Annotated[str, Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")]
    end: Annotated[str, Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")]
    sample: Annotated[int, Field(ge=1, le=10**9)]


class Result(Claim):
    source: ID
    dataset: Literal[
        "worldbank.gdp",
        "shopping.observation",
        "book.edition",
        "inflearn.course",
        "localdata",
    ]
    revision: ID
    run: ID
    method: Literal["count", "mean", "min", "max"]
    mode: Literal["historic", "snapshot"]
    scope: ID
    filters: Annotated[list[ID], Field(max_length=12)]
    missing: Literal["exclude", "none"]
    exclusions: Annotated[list[ID], Field(max_length=12)]
    verified: bool
    proof: SHA
    entity: ID | None = None


class Related(Record):
    service: Literal["webr", "mirtype"]
    content_id: ID
    kind: ID
    url: Annotated[str, Field(max_length=512)]
    visibility: Literal["public", "private", "withdrawn", "unconfirmed"]
    checked_at: str


class Asset(Record):
    mime: Literal["image/png", "image/jpeg", "image/webp", "application/pdf"]
    sha256: SHA
    source: ID
    checked: bool


WDI_URL = (
    "https://api.worldbank.org/v2/country/KOR;JPN;USA/indicator/NY.GDP.PCAP.KD"
    "?date=2015:2024&format=json&per_page=100"
)


class Catalog(Record):
    """Private owner input. A manuscript cannot contribute records to this catalog."""

    origin: Literal["synthetic", "reviewed"]
    economics_snapshot: Annotated[str, Field(max_length=16384)] | None = None
    sources: Annotated[dict[ID, Source], Field(max_length=24)]
    results: Annotated[dict[ID, Result], Field(max_length=12)]
    entities: Annotated[dict[ID, Entity], Field(max_length=16)]
    related: Annotated[dict[ID, Related], Field(max_length=12)]
    assets: Annotated[dict[ID, Asset], Field(max_length=8)]


class Copy(Record):
    title: Label
    summary: Annotated[str, Field(min_length=1, max_length=600)]
    body: Annotated[str, Field(min_length=1, max_length=12000)]
    figure_title: Label | None = None
    description: Label | None = None


class Translation(Copy):
    source_revision: SHA
    parent: ID | None


class Draft(Record):
    service: Literal["statground"]
    kind: ID
    key: Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9-]{0,95}$")]
    parent: ID | None
    category: ID
    tags: Annotated[list[ID], Field(max_length=12)]
    language: Locale
    original: Copy
    targets: Annotated[list[Locale], Field(max_length=22)]
    translations: Annotated[dict[Locale, Translation], Field(max_length=22)]
    sources: Annotated[list[ID], Field(max_length=24)]
    entities: Annotated[list[Entity], Field(max_length=16)]
    related: Annotated[list[ID], Field(max_length=12)]
    assets: Annotated[list[ID], Field(max_length=8)]
    claim: Claim | None
    figure: Literal["table", "bar"] | None

    def source_revision(self, catalog):
        # Link translations to the actual selected evidence, not mutable catalog aliases.
        refs = {
            "sources": [catalog.sources[k].model_dump(exclude={"checked_at"}) for k in self.sources],
            "assets": [catalog.assets[k].model_dump() for k in self.assets],
            "related": [catalog.related[k].model_dump(exclude={"checked_at"}) for k in self.related],
            "result": catalog.results[self.claim.result_id].model_dump() if self.claim else None,
        }
        return digest(canonical([self.model_dump(exclude={"parent", "translations", "targets"}), refs]))


def instant(value):
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        require(parsed.tzinfo is not None, "invalid_time")
        return parsed.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        raise Invalid("invalid_time") from None


def valid_url(url, hosts):
    if not url or not re.fullmatch(r"https://[a-z0-9.-]+/[A-Za-z0-9._/-]*", url):
        return False
    parts = urlsplit(url)
    return (
        parts.netloc in hosts
        and "//" not in parts.path
        and not set(parts.path.split("/")) & {".", ".."}
        and not re.search(
            r"/(out|affiliate|redirect|admin|internal|api|account)(/|$)",
            parts.path.lower(),
        )
    )


def check_copy(copy, claim, figure, shopping):
    # All numerical text is rendered from one owner-checked claim, in every locale.
    for text in (
        copy.title,
        copy.summary,
        copy.body,
        copy.figure_title or "",
        copy.description or "",
    ):
        text = unicodedata.normalize("NFKC", text.replace("{{result}}", ""))
        require(not any(c.isnumeric() for c in text), "numeric_mismatch")
        if shopping:
            require(
                not re.search(
                    r"전체\s*시장|시장\s*전체|거래\s*실적|실제\s*판매|역대\s*최저|커미션|"
                    r"market[- ]wide|actual sales|all[- ]time low|commission",
                    text,
                    re.IGNORECASE,
                ),
                "unsupported_price_claim",
            )
        require(
            not re.search(
                r"[{}@/=\\`$€£¥₩%]|\w\.\w|\b(?:javascript|onclick|onerror|password|credential|token|"
                r"select|insert|drop|execute|eval|script|dsn|krw|usd|percent)\b|원화|달러|퍼센트",
                text,
                re.IGNORECASE,
            ),
            "unsafe_text",
        )
    require(
        all(
            "{{result}}" not in text
            for text in (copy.title, copy.summary, copy.figure_title or "", copy.description or "")
        ),
        "numeric_mismatch",
    )
    require(("{{result}}" in copy.body) == bool(claim), "numeric_mismatch")
    require(
        bool(copy.figure_title) == bool(figure) == bool(copy.description),
        "invalid_figure",
    )


def check_result(draft, catalog, now):
    claim = draft.claim
    if not claim:
        require(
            draft.kind not in ("analysis", "shopping") and not draft.figure,
            "missing_evidence",
        )
        return
    result = catalog.results.get(claim.result_id)
    require(
        result and result.verified and result.result_id == claim.result_id,
        "missing_evidence",
    )
    require(result.source in draft.sources, "missing_source")
    source = catalog.sources[result.source]
    require(result.revision == source.revision, "data_revision_mismatch")
    for field in Claim.model_fields:
        require(getattr(claim, field) == getattr(result, field), field + "_mismatch")
    start, end = date.fromisoformat(result.start), date.fromisoformat(result.end)
    observed = instant(source.observed_at)
    require(start <= end <= observed.date() and (end - start).days < 3660, "period_mismatch")
    if result.mode == "snapshot":
        require(
            now - observed <= timedelta(days=7) and (now.date() - end).days <= 7,
            "stale_data",
        )
    if result.method == "count":
        require(
            result.unit == "records" and result.value == str(result.sample),
            "numeric_mismatch",
        )
    if result.dataset == "worldbank.gdp":
        require(
            source.provider == "worldbank"
            and source.kind == "dataset"
            and (result.method == "count" or result.unit == "constant-2015-USD"),
            "dataset_mismatch",
        )
        require(
            catalog.origin == "reviewed"
            and catalog.economics_snapshot
            and source.url == WDI_URL
            and instant(source.observed_at) == instant("2026-10-03T11:52:50Z")
            and economic_result(catalog.economics_snapshot.encode(), result.scope, result.method)
            == result.model_dump(),
            "unknown_snapshot",
        )
    elif result.dataset == "localdata":
        require(
            source.provider == "localdata" and result.method == "count",
            "dataset_mismatch",
        )
    else:
        expected = {
            "shopping.observation": "product",
            "book.edition": "book",
            "inflearn.course": "course",
        }
        require(
            result.entity in {e.canonical_id for e in draft.entities}
            and catalog.entities[result.entity].kind == expected[result.dataset]
            and catalog.entities[result.entity].source == result.source,
            "entity_mismatch",
        )
        if result.dataset == "shopping.observation":
            require(
                result.scope == "observed-sample"
                and result.mode == "snapshot"
                and result.unit == "price"
                and Decimal(result.value) >= 0,
                "observation_required",
            )
        else:
            require(result.method == "count", "dataset_mismatch")
    require(
        (
            result.currency == "USD"
            if result.unit == "constant-2015-USD"
            else bool(result.currency) == (result.unit == "price")
        ),
        "currency_mismatch",
    )
    require(
        draft.kind != "shopping" or result.dataset == "shopping.observation",
        "observation_required",
    )


def check(draft, catalog, now):
    require(draft.kind in TYPES, "unsupported_type")
    require(draft.sources, "missing_source")
    for group in (
        draft.sources,
        draft.targets,
        draft.tags,
        draft.related,
        draft.assets,
        [e.canonical_id for e in draft.entities],
    ):
        require(len(set(group)) == len(group), "duplicate_reference")
    require(
        draft.language in LANGUAGES
        and draft.language not in draft.targets
        and set(draft.translations) <= set(draft.targets) <= set(LANGUAGES),
        "unsupported_language",
    )
    for key in draft.sources:
        item = catalog.sources.get(key)
        require(item, "unknown_source")
        require(
            item.status == "verified" and item.url,
            "source_" + item.status if item.url else "source_unconfirmed",
        )
        hosts = HOSTS - {"source.example"} if catalog.origin == "reviewed" else {"source.example"}
        wdi = catalog.origin == "reviewed" and item.provider == "worldbank" and item.url == WDI_URL
        require((wdi or valid_url(item.url, hosts)) and item.language in LANGUAGES, "invalid_source")
        if catalog.origin == "reviewed":
            domains = {
                "product": {"item.gmarket.co.kr", "www.kurly.com"},
                "course": {"www.inflearn.com"},
                "book": {"books.google.com", "openlibrary.org", "www.nl.go.kr"},
                "notice": {"www.statground.net"},
            }
            if item.kind in domains:
                require(urlsplit(item.url).netloc in domains[item.kind], "invalid_source")
        require(item.rights in ("test", "redistributable"), "rights_unconfirmed")
        require(
            instant(item.observed_at) <= instant(item.checked_at) <= now
            and now - instant(item.checked_at) <= timedelta(days=7),
            "stale_source",
        )
    if draft.kind == "notice":
        require(
            any(
                catalog.sources[k].kind == "notice" and catalog.sources[k].provider == "statground"
                for k in draft.sources
            ),
            "unverified_notice",
        )
    for e in draft.entities:
        require(
            catalog.entities.get(e.canonical_id) == e
            and e.source in draft.sources
            and catalog.sources[e.source].kind == e.kind,
            "invalid_" + e.kind,
        )
        if e.kind == "product":
            require(e.option and e.condition and e.shipping, "incomplete_offer")
        else:
            require(e.language and (e.kind != "book" or e.edition), "invalid_" + e.kind)
    for key in draft.assets:
        item = catalog.assets.get(key)
        require(item and item.checked and item.source in draft.sources, "invalid_asset")
    for key in draft.related:
        link = catalog.related.get(key)
        require(
            link
            and valid_url(
                link.url,
                {"www.web-r.org"} if link.service == "webr" else {"www.mirtype.com"},
            ),
            "invalid_related",
        )
        require(
            link.visibility == "public"
            and timedelta(0) <= now - instant(link.checked_at) <= timedelta(days=1),
            "related_unavailable",
        )
    check_result(draft, catalog, now)
    shopping = any(entity.kind == "product" for entity in draft.entities)
    check_copy(draft.original, draft.claim, draft.figure, shopping)
    for translated in draft.translations.values():
        require(translated.source_revision == draft.source_revision(catalog), "stale_translation")
        check_copy(translated, draft.claim, draft.figure, shopping)


def validate(draft, catalog, now):
    try:
        if isinstance(draft, dict) and draft.get("service") != "statground":
            raise Invalid("wrong_service")
        item = Draft.model_validate(draft)
        manifest = Catalog.model_validate(catalog)
        check(item, manifest, now)
        return item, manifest
    except Invalid:
        raise
    except (ValidationError, ValueError, OverflowError, TypeError):
        raise Invalid("invalid_schema") from None


def preview(draft, catalog, lang):
    """Private inert TEST fragment. No network, user markup or chart callbacks."""
    require(lang == draft.language or lang in draft.translations, "translation_missing")
    copy = draft.original if lang == draft.language else draft.translations[lang]
    figure = ""
    value = ""
    if draft.claim:
        result = catalog.results[draft.claim.result_id]
        value = f"{result.value} {result.unit} {result.currency or ''} ({result.start} – {result.end}, n={result.sample})"
        if draft.figure:
            figure = (
                f'<table data-view="{draft.figure}"><caption>{escape(copy.figure_title)}</caption>'
                f'<tr><th scope="row">{escape(copy.description)}</th><td>{value}</td></tr></table>'
            )
    sources = "".join(
        f"<li>{escape(catalog.sources[k].title)} · {escape(catalog.sources[k].provider)} "
        f"· {escape(catalog.sources[k].url)}</li>"
        for k in draft.sources
    )
    related = "".join(
        f"<li>{escape(catalog.related[k].service)} · {escape(catalog.related[k].url)}</li>"
        for k in draft.related
    )
    return (
        f'<meta name="robots" content="noindex,nofollow"><article lang="{lang}">'
        f"<strong>TEST · {catalog.origin}</strong><h1>{escape(copy.title)}</h1>"
        f"<p>{escape(copy.summary)}</p><p>{escape(copy.body).replace('{{result}}', value)}</p>"
        f"{figure}<footer><ul>{sources}{related}</ul></footer></article>"
    )


def economic_result(raw, country, method):
    """Bounded offline replay of the existing educational snapshot. No remote lookups."""
    require(len(raw) <= 16384 and digest(raw) == WORLD_BANK, "unknown_snapshot")
    require(
        country in ("KOR", "JPN", "USA") and method in ("count", "min", "max", "mean"),
        "unsupported_query",
    )
    data = json.loads(raw, parse_float=Decimal)
    rows = next(c["observations"] for c in data["countries"] if c["code"] == country)
    values = [Decimal(str(row["value"])) for row in rows if row["value"] is not None]
    require(0 < len(values) <= 10, "sample_mismatch")
    value = {
        "count": len(values),
        "min": min(values),
        "max": max(values),
        "mean": sum(values) / len(values),
    }[method]
    run = digest(canonical([WORLD_BANK, country, method]))
    return Result(
        source="wdi",
        dataset="worldbank.gdp",
        revision=WORLD_BANK,
        result_id=run,
        run=run,
        mode="historic",
        method=method,
        scope=country,
        filters=[country],
        missing="exclude",
        exclusions=[],
        verified=True,
        proof=WORLD_BANK,
        value=str(value),
        sample=len(values),
        start="2015-01-01",
        end="2024-12-31",
        unit="records" if method == "count" else "constant-2015-USD",
        currency=None if method == "count" else "USD",
    ).model_dump()
