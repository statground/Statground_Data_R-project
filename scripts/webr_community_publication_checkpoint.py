"""Verify the Community publisher's existing checkpoints on any owner runner."""

import argparse
import json
from pathlib import Path
import sys
from uuid import UUID

from export_community_cdn import (
    GENERATION_PROOF_SCHEMA, SHA256_RE, generation_export_result, go_canonical_json_bytes,
    normalize_generation,
)
from owned_publication import digest, strict_json


MAX_CHECKPOINT_BYTES = 1 << 20


class CheckpointError(ValueError):
    pass


def read_checkpoint(path):
    with path.open("rb") as file:
        body = file.read(MAX_CHECKPOINT_BYTES + 1)
    if len(body) > MAX_CHECKPOINT_BYTES:
        raise CheckpointError("checkpoint_size")
    record = strict_json(body)
    if not isinstance(record, dict):
        raise CheckpointError("checkpoint_record")
    return record


def positive_int(value):
    return type(value) is int and value > 0


def valid_digest(value):
    return isinstance(value, str) and SHA256_RE.fullmatch(value) is not None


def nonzero_uuid(value):
    if not isinstance(value, str):
        return False
    try:
        parsed = UUID(value)
    except ValueError:
        return False
    return parsed.int != 0 and str(parsed) == value


def verify_export(generation, parent, report, proof):
    if (proof.get("schema") != GENERATION_PROOF_SCHEMA or proof.get("generation") != generation
            or proof.get("complete") is not True or not positive_int(proof.get("item_count"))
            or not all(valid_digest(proof.get(field)) for field in ("identity_hash", "content_hash"))):
        raise CheckpointError("generation_proof")
    if (report.get("export_deferred") is not False
            or any(report.get(key) != value for key, value in generation_export_result(proof).items())
            or report.get("generation_complete") is not True
            or not positive_int(report.get("generation_item_count"))):
        raise CheckpointError("export_receipt")
    parent_digest = digest(go_canonical_json_bytes(parent))
    if (report.get("locale_parent_generation") != parent.get("generation")
            or report.get("locale_parent_authority") != parent_digest):
        raise CheckpointError("export_parent_changed")
    if (report.get("workshop_complete") is not True or not positive_int(report.get("workshop_item_count"))
            or not positive_int(report.get("workshop_post_count"))
            or report.get("workshop_export") != report["workshop_item_count"]
            or not all(valid_digest(report.get(field)) for field in ("workshop_identity_hash", "workshop_content_hash"))
            or report.get("workshop_catalog_token") != report["workshop_content_hash"]):
        raise CheckpointError("workshop_export")
    result = {"generation": generation, "parent_authority_sha256": parent_digest,
              "generation_item_count": proof["item_count"], "workshop_item_count": report["workshop_item_count"]}
    if "editorial_handoff_status" in report:
        status = report["editorial_handoff_status"]
        if status not in ("selected", "parent_changed"):
            raise CheckpointError("editorial_handoff_state")
        result["editorial_handoff_status"] = status
    return result


def verify_preflight(generation, parent, receipt):
    if (receipt.get("status") != "preflight_pass" or receipt.get("generation") != generation
            or not positive_int(receipt.get("reader_count"))):
        raise CheckpointError("reader_preflight_receipt")
    if receipt.get("current_generation") is None:
        raise CheckpointError("bootstrap_required")
    if receipt["current_generation"] != normalize_generation(parent.get("generation")):
        raise CheckpointError("preflight_parent_changed")
    return {key: receipt[key] for key in ("status", "current_generation", "reader_count")}


def verify_release(generation, receipt):
    if (receipt.get("status") not in ("released", "already_released") or receipt.get("generation") != generation
            or not positive_int(receipt.get("reader_count")) or not positive_int(receipt.get("fence_token"))
            or receipt.get("withdrawal_ack") is not True):
        raise CheckpointError("release_receipt")
    ids = ("transition_id", "ack_uuid")
    if receipt["status"] == "released":
        ids += ("marker_id", "pointer_id")
    if not all(nonzero_uuid(receipt.get(name)) for name in ids):
        raise CheckpointError("release_receipt_identity")
    fields = ("status", "generation", "reader_count", "fence_token", "withdrawal_ack") + ids
    return {key: receipt[key] for key in fields}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="stage", required=True)
    export = commands.add_parser("export")
    export.add_argument("--generation", required=True)
    export.add_argument("--parent", required=True, type=Path)
    export.add_argument("--report", required=True, type=Path)
    export.add_argument("--proof", required=True, type=Path)
    preflight = commands.add_parser("preflight")
    preflight.add_argument("--generation", required=True)
    preflight.add_argument("--parent", required=True, type=Path)
    preflight.add_argument("--receipt", required=True, type=Path)
    release = commands.add_parser("release")
    release.add_argument("--generation", required=True)
    release.add_argument("--receipt", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        if args.stage == "export":
            result = verify_export(normalize_generation(args.generation), read_checkpoint(args.parent),
                                   read_checkpoint(args.report), read_checkpoint(args.proof))
        elif args.stage == "preflight":
            result = verify_preflight(normalize_generation(args.generation), read_checkpoint(args.parent),
                                      read_checkpoint(args.receipt))
        else:
            result = verify_release(normalize_generation(args.generation), read_checkpoint(args.receipt))
    except CheckpointError as exc:
        print(json.dumps({"stage": args.stage, "result": "blocked", "reason": str(exc)}), file=sys.stderr)
        return 2
    except (OSError, ValueError, TypeError, SystemExit):
        print(json.dumps({"stage": args.stage, "result": "blocked", "reason": "checkpoint_input"}), file=sys.stderr)
        return 2
    print(json.dumps({"stage": args.stage, "result": "pass", **result}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
