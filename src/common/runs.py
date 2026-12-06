from contextlib import contextmanager
import fcntl
import json
import os
import re
import tempfile
from pathlib import Path


def publish(root, run_id, stage, metadata):
    """Publish an immutable stage manifest atomically on one local filesystem."""
    for name in (run_id, stage):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", name):
            raise ValueError("invalid run or stage identifier")
    if metadata.get("dataset") not in {
        "fixture",
        "assignment",
        "demo",
        "fault-injection",
    }:
        raise ValueError("invalid dataset class")
    if not metadata.get("revision") or not all(
        isinstance(metadata.get(k), dict) for k in ("checksums", "settings")
    ):
        raise ValueError("missing provenance")
    data = json.dumps(
        dict(metadata, run_id=run_id, stage=stage), sort_keys=True, allow_nan=False
    )
    directory = Path(root) / run_id
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{stage}.json"
    with tempfile.NamedTemporaryFile(dir=directory, mode="w", delete=False) as temp:
        try:
            temp.write(data)
            temp.flush()
            os.fsync(temp.fileno())
            try:
                os.link(temp.name, target)
            except FileExistsError:
                if target.read_text() != data:
                    raise ValueError("conflicting stage manifest")
        finally:
            os.unlink(temp.name)
    return target


@contextmanager
def stage_attempt(root, run_id, stage):
    """Hold an exclusive stage lock and retain each attempt's diagnostic files."""
    for name in (run_id, stage):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", name):
            raise ValueError("invalid run or stage identifier")
    directory = Path(root) / run_id / "attempts" / stage
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        attempt = Path(tempfile.mkdtemp(dir=directory))
        try:
            yield attempt
        except Exception as error:
            (attempt / "failure.txt").write_text(str(error))
            raise
