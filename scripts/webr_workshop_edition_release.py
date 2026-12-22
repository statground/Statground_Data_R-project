"""Verify the scoped owner handoff and public useR! 2004 edition release."""

import argparse
from pathlib import Path
from time import monotonic

from community_editorial_handoff import SignedEditorialInput, read_handoff
from owned_publication import Blocked, digest, strict_json
from qualify_webr_workshop_editions import KIND
from webr_community_publication_fallback import WORKSHOP_EDITION_PARENT

HANDOFF = Path(
    "/var/lib/webr-community-editorial-verification/user2004-f7b745bd/editorial-handoff.json"
)
TRANSFER = "316ca3cbf34dd86032add9bd91e2efeec46689b76c04f6493d519cb369cbb780"
KEY = "62628a028e5fbea233ba3ff281fb7a5a8beeb79da50f896651409279fe0689ba"
EVENT = "rconf-user-2004"


def approved_editions():
    from materialize_community_publication_runtime import private_owner_bytes

    if digest(private_owner_bytes(HANDOFF.with_name("transfer-public-key"), 32)) != KEY:
        raise Blocked("workshop_edition_receiver_key")
    items, evidence = read_handoff(HANDOFF, WORKSHOP_EDITION_PARENT)
    item = items.get(KIND)
    if (set(items) != {KIND} or not isinstance(item, SignedEditorialInput)
            or evidence.get("editorial_transfer_receipt_sha256") != TRANSFER):
        raise Blocked("workshop_edition_protected_scope")
    return item


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, help="verify both public readers after this transition")
    args = parser.parse_args()
    item = approved_editions()
    editions = item.candidate["workshop_editions"]
    if set(editions) != {EVENT}:
        raise Blocked("workshop_edition_protected_identity")
    if args.receipt is None:
        item.verify_testgo()
        print(HANDOFF)
        return
    from workshop_edition_readback import verify_workshop_editions_published

    receipt = strict_json(args.receipt.read_bytes())
    if receipt.get("status") not in {"released", "already_released"}:
        raise Blocked("workshop_edition_release_receipt")
    readers = verify_workshop_editions_published(editions, receipt["transition_id"], monotonic() + 210)
    for address, verified in readers.items():
        print(address, verified["community_authority"], verified["workshop_edition_sha256"][EVENT])


if __name__ == "__main__":
    main()
