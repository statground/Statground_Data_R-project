"""Bind the Notebook TEST writer to an explicitly approved, healthy reader."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import stat
from tempfile import NamedTemporaryFile

from webr_owned_notebook_testgo import CONFIG, TARGET, canonical, digest, docker, inspect


READER = "web_r_go-web-1"
COMPOSE_DIRECTORY = "/home/lv999/django/Web-R/web_r_go"


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def approved_reader(container, image, source):
    row, = json.loads(docker("inspect", "--type", "container", READER))
    labels = row["Config"]["Labels"]
    require(row["Id"] == container and row["Image"] == image
            and labels.get("org.opencontainers.image.revision") == source
            and labels.get("com.docker.compose.project") == "web_r_go"
            and labels.get("com.docker.compose.project.working_dir") == COMPOSE_DIRECTORY
            and labels.get("com.docker.compose.service") == "web", "notebook_testgo_approved_reader_mismatch")
    state = inspect({"container": container, "image": image})
    require(state["Running"] and state["Health"]["Status"] == "healthy"
            and state["StartedAt"] == row["State"]["StartedAt"], "notebook_testgo_approved_reader_not_healthy")
    return state["StartedAt"]


def install(data, metadata):
    with NamedTemporaryFile(dir=CONFIG.parent, prefix=".webr-notebook-testgo-", delete=False) as temporary:
        path = Path(temporary.name)
        try:
            os.fchown(temporary.fileno(), metadata.st_uid, metadata.st_gid)
            os.fchmod(temporary.fileno(), stat.S_IMODE(metadata.st_mode))
            temporary.write(data)
            temporary.flush()
            os.fsync(temporary.fileno())
            os.replace(path, CONFIG)
            directory = os.open(CONFIG.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            path.unlink(missing_ok=True)


def rebind(before_sha, container, image, source, apply):
    parent = TARGET.parent
    target_stat = parent.lstat()
    require(parent.resolve() == parent and stat.S_ISDIR(target_stat.st_mode)
            and target_stat.st_uid == 0 and not target_stat.st_mode & 0o022, "notebook_testgo_lock_boundary")
    # Use the existing stage/retire lock so an in-flight request cannot observe a partial change.
    lock_file = parent / "owned-test-editorial.lock"
    with os.fdopen(os.open(lock_file, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600), "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        metadata = CONFIG.lstat()
        require(stat.S_ISREG(metadata.st_mode) and metadata.st_uid == 0 and not metadata.st_mode & 0o022,
                "notebook_testgo_config_boundary")
        before = CONFIG.read_bytes()
        require(digest(before) == before_sha, "notebook_testgo_config_changed")
        config = json.loads(before)
        observed_start = approved_reader(container, image, source)
        if (config["container"], config["image"]) == (container, image):
            return {"state": "already_bound", "config_sha256": before_sha, "container": container, "source": source}
        after = canonical({**config, "container": container, "image": image}) + b"\n"
        if apply:
            require(CONFIG.read_bytes() == before, "notebook_testgo_config_changed")
            try:
                install(after, metadata)
                require(approved_reader(container, image, source) == observed_start,
                        "notebook_testgo_reader_changed_during_rebind")
            except Exception:
                if CONFIG.read_bytes() == after:
                    install(before, metadata)
                raise
        return {"state": "bound" if apply else "ready_to_bind", "config_sha256": digest(after),
                "prior_config_sha256": before_sha, "container": container, "source": source}


def exact_hash(length):
    def parse(value):
        if not re.fullmatch(f"[a-f0-9]{{{length}}}", value):
            raise argparse.ArgumentTypeError("expected full lowercase digest")
        return value
    return parse


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-config-sha256", required=True, type=exact_hash(64))
    parser.add_argument("--container", required=True, type=exact_hash(64))
    parser.add_argument("--image", required=True, type=exact_hash(64), help="Image digest without 'sha256:'")
    parser.add_argument("--source", required=True, type=exact_hash(40))
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if os.geteuid() != 0:
        parser.exit(2, "notebook_testgo_rebind_requires_root_operator\n")
    result = rebind(args.expected_config_sha256, args.container, "sha256:" + args.image, args.source, args.apply)
    print(json.dumps(result, separators=(",", ":")))


if __name__ == "__main__":
    main()
