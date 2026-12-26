"""Offline preflight for one owner-confirmed Dot TEST consent on a reader-enabled gateway.

No CLI, secret generation, DB writes or service activation. The operator supplies only
the hashes of the browser request handle and the new private pairing code. Treat
the returned configuration as private. Never print it or include it in a receipt.
"""

import json
import re
from copy import deepcopy
from hashlib import sha256

TEST_CASES = {
    "webr": ("testgo", "community.review"),
    "mirtype": ("test", "editorial.prepare"),
    "statground": ("testgo", "runtime.verify"),
}


def require(value, message):
    if not value:
        raise ValueError(message)


def plan_relink(db, config, request_hash, pair_hash, now):
    """Select the existing DCR client by its pending handle, never by recency or name."""
    require(db.execute("PRAGMA query_only").fetchone() == (1,), "Read-only view required")
    require(all(re.fullmatch("[a-f0-9]{64}", x) for x in (request_hash, pair_hash)), "Invalid digest")
    require(request_hash != pair_hash, "Pairing must be independent")
    pairs = config["pairing"]
    require(set(pairs) == {"operator", "verification"}, "Unexpected subject")
    operator = pairs["operator"]
    if operator["expires_at"] > now:
        # The gateway consumes each pairing once and retains its exact digest until expiry.
        # A different subject's marker or one ending earlier cannot retire an active code.
        require(
            db.execute(
                "SELECT 1 FROM oauth_state WHERE kind='used' AND key=? AND expires>=?",
                (operator["sha256"], operator["expires_at"]),
            ).fetchone(),
            "Existing pairing still active",
        )
    require(all(x["sha256"] != pair_hash for x in pairs.values()), "Pairing reuse")
    require(
        not db.execute("SELECT 1 FROM oauth_state WHERE kind='used' AND key=?", (pair_hash,)).fetchone(),
        "Pairing spent",
    )
    require(
        {k: (v["request"]["target_environment"], v["request"]["job_type"]) for k, v in config["cases"].items()}
        == TEST_CASES,
        "Unexpected TEST cases",
    )
    row = db.execute(
        "SELECT data,expires FROM oauth_state WHERE kind='pending' AND key=? AND expires>?",
        (request_hash, now + 90),
    ).fetchone()
    require(row, "Dot consent missing or expiring")
    pending = json.loads(row[0])
    cid, params = pending["client_id"], pending["params"]
    require(re.fullmatch("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", cid), "Unknown Dot client")
    require(
        params["resource"] == config["origin"] + "/dot-test-mcp/mcp"
        and params["scopes"] == ["dot:test"]
        and params.get("state")
        and re.fullmatch("[a-zA-Z0-9_-]{43}", params["code_challenge"]),
        "Unexpected resource, scope or authorization context",
    )
    callback = params["redirect_uri"]
    require(
        re.fullmatch(
            r"https://chatgpt\.com/(?:connector_platform_oauth_redirect|connector/oauth/[A-Za-z0-9_-]{12,120})",
            callback,
        ),
        "Unexpected ChatGPT callback",
    )
    client = db.execute(
        "SELECT data FROM oauth_state WHERE kind='client' AND key=? AND expires>?",
        (sha256(cid.encode()).hexdigest(), now + 90),
    ).fetchone()
    require(client, "DCR registration missing or expiring")
    registered = json.loads(client[0])
    require(
        registered["client_id"] == cid and registered["redirect_uris"] == [callback],
        "Client binding mismatch",
    )
    require(
        not db.execute(
            "SELECT 1 FROM oauth_state WHERE kind IN ('code','access','refresh') AND expires>=? "
            "AND json_extract(data,'$.client_id')=? AND json_extract(data,'$.subject')='operator'",
            (now, cid),
        ).fetchone(),
        "Reconcile active Dot grant first",
    )
    require(
        all(x["client_id"] != cid for x in config["profiles"]) and config["reader"]["client_id"] != cid,
        "Existing profile requires review",
    )
    candidate = deepcopy(config)
    candidate["pairing"]["operator"] = {"sha256": pair_hash, "expires_at": min(row[1], now + 900)}
    candidate["profiles"].append(
        {
            "subject": "operator",
            "client_id": cid,
            "principal": "dot-operator-" + sha256(cid.encode()).hexdigest()[:16],
            "services": {k: ["read", "submit"] for k in TEST_CASES},
        }
    )
    return candidate
