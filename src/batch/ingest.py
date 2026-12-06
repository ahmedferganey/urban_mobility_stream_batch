import csv
import fcntl
import re
from urllib.error import HTTPError
import hashlib
import json
import shutil
import tempfile
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from batch.storage import arguments, session, Storage, REPORTS, REVISION
from common.runs import publish, stage_attempt

COLUMNS = "ride_id rideable_type started_at ended_at start_station_name start_station_id end_station_name end_station_id start_lat start_lng end_lat end_lng member_casual".split()
CAP = 5_000_000_000


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def acquire(path, url):
    """Resume a partial transfer and cache only a verified, complete ZIP."""
    checksum = path.with_suffix(".sha256")
    with path.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if path.exists() and checksum.exists() and digest(path) == checksum.read_text():
            return checksum.read_text()
        partial = path.with_suffix(".partial")
        offset = partial.stat().st_size if partial.exists() else 0
        request = urllib.request.Request(
            url, headers={"Range": f"bytes={offset}-"} if offset else {}
        )
        try:
            response = urllib.request.urlopen(request, timeout=120)
        except HTTPError as error:
            if error.code != 416 or not offset:
                raise
            response = urllib.request.urlopen(url, timeout=120)
        with response:
            append = response.status == 206
            if append and not response.headers.get("Content-Range", "").startswith(
                f"bytes {offset}-"
            ):
                raise ValueError(f"unexpected resume offset for {url}")
            with partial.open("ab" if append else "wb") as output:
                shutil.copyfileobj(response, output)
        try:
            with zipfile.ZipFile(partial) as archive:
                if archive.testzip():
                    raise zipfile.BadZipFile("CRC mismatch")
        except zipfile.BadZipFile:
            partial.unlink()
            raise
        value = digest(partial)
        partial.replace(path)
        checksum.write_text(value)
        return value


def inventory(dataset, cache):
    if dataset == "fixture":
        return [
            (p, None, p.name, p.stat().st_size)
            for p in sorted(Path("/workspace/tests/fixtures/batch/raw").glob("*.csv"))
        ], {}
    parts, archives = [], {}
    for month in range(1, 8):
        name = f"2025{month:02}-citibike-tripdata.zip"
        url = "https://s3.amazonaws.com/tripdata/" + name
        path = cache / name
        checksum = acquire(path, url)
        with zipfile.ZipFile(path) as z:
            members = [
                m
                for m in z.infolist()
                if m.filename.lower().endswith(".csv")
                and "__MACOSX" not in Path(m.filename).parts
                and not Path(m.filename).name.startswith("._")
            ]
            if not members or len(set(m.filename for m in members)) != len(members):
                raise ValueError(f"missing or duplicate CSV members in {name}")
            indices = []
            for member in members:
                basename = Path(member.filename).name
                match = re.fullmatch(
                    rf"2025{month:02}-citibike-tripdata(?:_(\d+))?\.csv", basename, re.I
                )
                if not match:
                    raise ValueError(f"unexpected NYC CSV part {member.filename}")
                indices.append(int(match[1] or 1))
            if sorted(indices) != list(range(1, len(indices) + 1)):
                raise ValueError(f"incomplete CSV part sequence in {name}")
            parts.extend(
                (path, m.filename, f"{month:02}/{m.filename}", m.file_size)
                for m in members
            )
        archives[name] = dict(url=url, bytes=path.stat().st_size, sha256=checksum)
    return parts, archives


def run():
    args = arguments(True)
    with stage_attempt(REPORTS, args.run_id, "ingest") as attempt:
        manifest = REPORTS / args.run_id / "ingest.json"
        if manifest.exists():
            old = json.loads(manifest.read_text())
            if old["dataset"] != args.dataset or old["revision"] != REVISION:
                raise ValueError("conflicting run")
            if args.dataset == "fixture":
                parts, _ = inventory("fixture", Path("/cache"))
                if old["checksums"] != {name: digest(path) for path, _, name, _ in parts}:
                    raise ValueError("fixture changed since ingestion")
            return
        cache = Path("/cache")
        parts, archives = inventory(args.dataset, cache)
        total = sum(item[3] for item in parts)
        if not parts or total > CAP:
            (attempt / "size-conflict.json").write_text(
                json.dumps(
                    dict(
                        bytes=total,
                        archives=archives,
                        parts=[(n, b) for _, _, n, b in parts],
                    )
                )
            )
            raise ValueError(
                "input empty or exceeds logical CSV byte cap; inspect inventory"
            )
        spark = session("batch-ingest")
        store = Storage(spark, args.run_id, "raw")
        store.fs.mkdirs(store.path(store.temp))
        records = []
        for i, (archive, member, name, size) in enumerate(parts):
            with tempfile.TemporaryDirectory() as tmp:
                local = archive
                if member:
                    local = Path(tmp) / "part.csv"
                    with zipfile.ZipFile(archive) as z:
                        with z.open(member) as src, local.open("wb") as dst:
                            shutil.copyfileobj(src, dst)
                with local.open(encoding="utf-8-sig", newline="") as f:
                    reader = csv.reader(f, strict=True)
                    header = next(reader)
                    if sorted(header) != sorted(COLUMNS):
                        raise ValueError(f"unexpected header in {name}")
                    rows = sum(1 for row in reader if row)
                checksum = digest(local)
                target = f"/part-{i:05}.csv"
                path = store.path(store.temp + target)
                store.fs.copyFromLocalFile(
                    False, False, store.path(local.as_uri()), path
                )
                stream = store.fs.open(path)
                try:
                    actual = (
                        store.jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(
                            stream
                        )
                    )
                finally:
                    stream.close()
                if store.fs.getFileStatus(path).getLen() != size or actual != checksum:
                    raise ValueError(f"HDFS verification failed for {name}")
                records.append(
                    dict(
                        source=name,
                        archive=archive.name,
                        path=store.final + target,
                        bytes=size,
                        rows=rows,
                        sha256=checksum,
                        header=header,
                    )
                )
        store.commit()
        publish(
            REPORTS,
            args.run_id,
            "ingest",
            dict(
                dataset=args.dataset,
                revision=REVISION,
                settings={"cap": CAP},
                checksums={r["source"]: r["sha256"] for r in records},
                parts=records,
                archives=archives,
                bytes=total,
                rows=sum(r["rows"] for r in records),
                loaded_at=datetime.now(timezone.utc).isoformat(),
            ),
        )
        spark.stop()


if __name__ == "__main__":
    run()
