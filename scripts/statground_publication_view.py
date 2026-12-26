"""Optional read-only MCP adapter. No filesystem, network, publisher or authorization calls."""

import re
from datetime import datetime, timedelta, timezone


def publication_view(review, observed):
    """Use only an owner-supplied dated observation. No client-provided selector."""
    unknown = {"state": "unknown"}
    if not isinstance(review, dict) or not isinstance(observed, dict):
        return unknown
    item = review.get("editorial")
    if (
        not isinstance(item, dict)
        or review.get("service") != "statground"
        or review.get("environment") != "testgo"
    ):
        return unknown
    try:
        if not (
            observed["service"] == "statground"
            and observed["environment"] == "production"
            and observed["active"] is True
            and observed["verification"] == "verified"
            and observed["visibility"] in ("public", "private", "withdraw", "archive")
            and re.fullmatch("[0-9a-f]{64}", observed["generation"])
            and re.fullmatch("[0-9a-f]{64}", observed["consumer_sha256"])
            and observed["content_id"] == item["content_id"]
            and observed["revision"] == item["revision"]
        ):
            return unknown
        observed_at = datetime.fromisoformat(observed["observed_at"])
        age = datetime.now(timezone.utc) - observed_at  # noqa: UP017 - owner runs Python 3.10
        if not timedelta() <= age <= timedelta(minutes=15):
            return unknown
        return {
            "state": "observed",
            "layer": "L3",
            "environment": "production",
            **{
                key: observed[key]
                for key in (
                    "observed_at",
                    "generation",
                    "content_id",
                    "revision",
                    "visibility",
                )
            },
        }
    except (KeyError, ValueError, TypeError, OverflowError):
        return unknown
