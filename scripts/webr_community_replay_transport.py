"""Exchange one replay ciphertext through the private SQL repository."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import time
import urllib.error
import urllib.request


SOURCE_REPO = "statground/Statground_Data_R-project"
PRIVATE_REPO = "statground/Statground_SQL"
MAX_RESPONSE_BYTES = 1024 * 1024


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def github_json(repository, route, token, payload=None):
    if not token:
        raise SystemExit("Required GitHub role is unavailable.")
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": "Bearer " + token,
        "X-GitHub-Api-Version": "2022-11-28",
    }
    body = None
    if payload is not None:
        body = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    endpoint = f"https://api.github.com/repos/{repository}/{route}"
    request = urllib.request.Request(endpoint, data=body, headers=headers)
    with OPENER.open(request, timeout=15) as response:
        raw = response.read(MAX_RESPONSE_BYTES + 1)
    if len(raw) > MAX_RESPONSE_BYTES:
        raise ValueError("Unexpected GitHub response size.")
    return json.loads(raw)


def announce(run_id, certificate):
    source_commit = os.environ["GITHUB_SHA"]
    if not re.fullmatch("[0-9a-f]{40}", source_commit):
        raise ValueError("Unexpected workflow source commit.")
    recipient_pem = certificate.read_text(encoding="ascii")
    if not re.fullmatch(r"-----BEGIN CERTIFICATE-----\n[A-Za-z0-9+/=\n]+-----END CERTIFICATE-----\n", recipient_pem):
        raise ValueError("Unexpected public certificate.")
    tag_name = f"webr-community-replay-recipient-{run_id}"
    token = os.environ.get("CERTIFICATE_REF_TOKEN")
    tag = github_json(SOURCE_REPO, "git/tags", token, {
        "tag": tag_name,
        "message": recipient_pem,
        "object": source_commit,
        "type": "commit",
        "tagger": {"name": "Web-R Community replay", "email": "41898282+github-actions[bot]@users.noreply.github.com"},
    })
    github_json(SOURCE_REPO, "git/refs", token, {"ref": f"refs/tags/{tag_name}", "sha": tag["sha"]})
    print("Published the one-run public recipient certificate.", flush=True)


def receive(run_id, destination):
    token = os.environ.get("SQL_READ_TOKEN")
    tag_name = f"webr-community-replay-relay-{run_id}"
    deadline = time.monotonic() + 22 * 60
    while True:
        try:
            ref = github_json(PRIVATE_REPO, f"git/ref/tags/{tag_name}", token)
            break
        except urllib.error.HTTPError as error:
            error.close()
            if error.code != 404 or time.monotonic() >= deadline:
                raise
        time.sleep(8)

    target = ref["object"]
    sha = target["sha"]
    if ref["ref"] != f"refs/tags/{tag_name}" or target["type"] != "blob" or not re.fullmatch("[0-9a-f]{40}", sha):
        raise ValueError("Unexpected relay reference.")
    blob = github_json(PRIVATE_REPO, f"git/blobs/{sha}", token)
    if blob["sha"] != sha or blob["encoding"] != "base64":
        raise ValueError("Unexpected encrypted blob response.")
    payload = base64.b64decode("".join(blob["content"].split()), validate=True)
    header = f"blob {len(payload)}\0".encode("ascii")
    if len(payload) != blob["size"] or hashlib.sha1(header + payload, usedforsecurity=False).hexdigest() != sha:
        raise ValueError("Encrypted blob did not match its address.")
    with destination.open("xb") as envelope:
        envelope.write(payload)
    print("Verified and received the private ciphertext object.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["announce", "receive"])
    parser.add_argument("file", type=Path)
    args = parser.parse_args()
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    if not re.fullmatch("[0-9]{5,20}", run_id) or os.environ.get("GITHUB_REPOSITORY") != SOURCE_REPO:
        raise SystemExit("This transport requires the bound GitHub workflow.")
    operation = announce if args.operation == "announce" else receive
    try:
        operation(run_id, args.file)
    except urllib.error.HTTPError as error:
        error.close()
        raise SystemExit(f"GitHub transport failed with HTTP {error.code}.") from None
    except (KeyError, OSError, ValueError):
        raise SystemExit("Private replay transport verification failed.") from None


if __name__ == "__main__":
    main()
