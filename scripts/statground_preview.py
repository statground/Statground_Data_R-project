"""Private SSR proof over stdio. No listening socket or alternate web URL."""

import json
import os
import select
import subprocess
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from owned_publication import canonical
from statground_readback import observe


@contextmanager
def go_reader(root, *, reviewed=False):
    proc = subprocess.Popen(
        [os.environ["SG_EDITORIAL_TEST_BINARY"], "-test.run=^TestEditorialPipe$"],
        cwd=Path(os.environ["SG_EDITORIAL_WEB"]) / "internal/web",
        env={
            "GOMAXPROCS": "2",
            "SG_EDITORIAL_TEST_PIPE": str(root),
            "SG_EDITORIAL_APPROVED_PREVIEW": "1" if reviewed else "0",
        },
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )

    def get(path):
        proc.stdin.write(path + "\n")
        proc.stdin.flush()
        if not select.select([proc.stdout], [], [], 15)[0]:
            raise TimeoutError("private renderer unavailable")
        reply = json.loads(proc.stdout.readline(8 << 20))
        return (
            reply["code"],
            {key: values[0] for key, values in reply["headers"].items()},
            reply["body"],
        )

    try:
        yield get
    finally:
        proc.stdin.close()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        finally:
            proc.stdout.close()


def preview_generation(publisher, generation):
    plan, model = publisher.plan(generation)
    _, before = publisher.history(plan["parent"])
    with TemporaryDirectory(dir=publisher.root) as temp:
        root = Path(temp)
        (root / "admission.lock").touch()
        (root / "current").write_text(generation)
        (root / (generation + ".json")).write_bytes(canonical(model))
        with go_reader(root, reviewed=publisher.env == "production") as get:
            return observe(generation, model, before, plan["content_id"], get)
