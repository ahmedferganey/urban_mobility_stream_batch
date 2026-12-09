"""Derive the assignment fingerprint from one explicitly linked chain of saved artifacts."""

import argparse
import csv
import hashlib
import json
import math
import errno
import re
import shutil
import tempfile
from datetime import date, timedelta
from pathlib import Path

from common.schemas import output_key, unique
from reconcile.inputs import identifier, span, validate_pass

METRICS = {
    "raw_bytes": "bytes",
    "raw_rows": "rows",
    "kept_rows": "rows",
    "distinct_start_stations": "stations",
    "first_drain_station": "station ID",
    "busiest_route": "station IDs and trips",
    "electric_member_p90": "minutes",
    "replay_week": "local dates and events",
    "drain_alerts": "alerts",
    "overdue_alerts": "alerts",
    "comparison": "local date and percent",
}
TABLES = (
    "quality",
    "daily",
    "fills",
    "drains",
    "demand",
    "peaks",
    "routes",
    "destinations",
    "bikes",
)
TOPICS = ("station_demand", "station_demand_top5", "bike_alerts", "bike_errors")
PROJECT = Path(__file__).resolve().parents[2]
CLASSES = ("fixture", "assignment", "demo", "fault-injection")


def dump(path, data):
    path.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")


def read(path):
    return json.loads(path.read_text())


def one(paths, description):
    paths = list(paths)
    if len(paths) > 1:
        raise ValueError("select one " + description)
    return next(iter(paths), None)


def checked_manifest(folder, stage):
    path = folder / (stage + ".json")
    if not path.is_file():
        return None
    data = read(path)
    if (
        data["run_id"] != folder.name
        or data["stage"] != stage
        or data["dataset"] not in CLASSES
    ):
        raise ValueError("manifest identity mismatch: " + str(path))
    return data


def tables(path):
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def batch_metrics(batch_dir, batch, ingest, population, record, copy):
    if ingest:
        parts = ingest["parts"]
        if (
            not parts
            or len({p["source"] for p in parts}) != len(parts)
            or ingest["checksums"] != {p["source"]: p["sha256"] for p in parts}
        ):
            raise ValueError("invalid loaded inventory")
        for key, metric in (("bytes", "raw_bytes"), ("rows", "raw_rows")):
            total = sum(p[key] for p in parts)
            if total != ingest[key] or any(p[key] < 0 for p in parts):
                raise ValueError("inconsistent ingestion totals")
            record(metric, total, batch_dir / "ingest.json")
    if batch and "kept" in batch:
        if (
            not 0 <= batch["kept"] <= batch["raw"]
            or ingest
            and batch["raw"] != ingest["rows"]
        ):
            raise ValueError("inconsistent cleaning totals")
        record("kept_rows", batch["kept"], batch_dir / "batch.json")
        if "distinct_start_stations" in batch:
            if not 0 <= batch["distinct_start_stations"] <= batch["kept"]:
                raise ValueError("invalid distinct start station count")
            record(
                "distinct_start_stations",
                batch["distinct_start_stations"],
                batch_dir / "batch.json",
            )
        elif population == "fixture" and (batch_dir / "clean.csv").exists():
            clean = tables(batch_dir / "clean.csv")
            if len(clean) == batch["kept"]:
                copy(batch_dir / "clean.csv")
                record(
                    "distinct_start_stations",
                    len({r["start_station_id"] for r in clean}),
                    batch_dir / "clean.csv",
                )
        for name in TABLES:
            path = batch_dir / (name + ".csv")
            if name not in batch["outputs"] or not path.is_file():
                continue
            copy(path)
            if name in ("drains", "routes", "bikes"):
                rows = tables(path)
                if name == "bikes":
                    row = one(
                        (
                            r
                            for r in rows
                            if (r["rideable_type"], r["member_casual"])
                            == ("electric_bike", "member")
                        ),
                        "electric/member group",
                    )
                    if row:
                        record("electric_member_p90", float(row["p90_minutes"]), path)
                    elif sum(int(r["trips"]) for r in rows) == batch["kept"]:
                        record(
                            "electric_member_p90",
                            None,
                            path,
                            reason="No electric/member trips in the complete grouped table",
                        )
                else:
                    row = one((r for r in rows if int(r["rank"]) == 1), "rank-one row")
                    metric = (
                        "first_drain_station" if name == "drains" else "busiest_route"
                    )
                    if row:
                        value = (
                            row["station"]
                            if name == "drains"
                            else dict(
                                start=row["start_station_id"],
                                end=row["end_station_id"],
                                trips=int(row["count"]),
                            )
                        )
                        record(metric, value, path)
                    elif batch["kept"] == 0 and not rows:
                        record(metric, None, path, reason="Cleaned population is empty")


def stream_metrics(stream, bounded, selected, destination, root, record):
    run, pass_id = bounded["run_id"], bounded["pass_id"]
    for topic in TOPICS:
        path = stream / (topic + ".jsonl")
        if not path.exists():
            continue
        target = destination / path.relative_to(root)
        target.parent.mkdir(parents=True, exist_ok=True)
        alerts = {"DRAIN_ALERT": 0, "OVERDUE_TRIP": 0}

        def keyed(lines):
            for line in lines:
                row = json.loads(line)
                if (row["pass_id"], row["run_id"]) != (pass_id, run):
                    raise ValueError("mixed stream pass")
                yield output_key(topic, row), row

        count = 0
        with path.open() as f, target.open("w") as out:
            for row in unique(keyed(f)):
                out.write(json.dumps(row, sort_keys=True) + "\n")
                count += 1
                if topic == "bike_alerts":
                    alerts[row["alert_type"]] += 1
        if count != bounded["counts"][topic] or count > span(
            bounded["output_start"][topic], bounded["output_stop"][topic]
        ):
            raise ValueError("incomplete sink export: " + topic)
        if topic == "bike_alerts":
            for key, kind in (
                ("drain_alerts", "DRAIN_ALERT"),
                ("overdue_alerts", "OVERDUE_TRIP"),
            ):
                record(key, alerts[kind], selected, path)


def comparison_metric(stream, day, replay, bounded, copy, record):
    summary_path = (
        stream / ("reconcile-" + date.fromisoformat(day).isoformat()) / "summary.json"
        if day
        else one(
            stream.glob("reconcile-*/summary.json"), "comparison with --local-date"
        )
    )
    if summary_path and summary_path.exists():
        summary = read(summary_path)
        if any(
            summary[k] != bounded[k]
            for k in ("dataset", "batch_run_id", "run_id", "pass_id", "checksums")
        ) or (
            summary["flink_job_id"],
            summary["input_start"],
            summary["input_stop"],
        ) != (bounded["job_id"], bounded["start"], bounded["stop"]):
            raise ValueError("mixed comparison lineage")
        local = summary["local_date"]
        if (
            summary_path.parent.name != "reconcile-" + local
            or not replay["week_start"] <= local < replay["week_end_exclusive"]
        ):
            raise ValueError("invalid comparison day")
        copy(summary_path)
        station_file = summary_path.parent / "stations.csv"
        for filename in ("stations.csv", "busiest-ten.csv", "discrepancies.json"):
            if (summary_path.parent / filename).is_file():
                copy(summary_path.parent / filename)
        if station_file.is_file():
            rows = tables(station_file)
            matched = sum(
                int(r["batch_departures"]) == int(r["stream_departures"]) for r in rows
            )
            if (
                not rows
                or len(rows) != len({r["station_id"] for r in rows})
                or (len(rows), matched) != (summary["compared"], summary["matched"])
                or not math.isclose(
                    100 * matched / len(rows), summary["exact_percentage"]
                )
            ):
                raise ValueError("incorrect station agreement")
            for r in rows:
                batch_count, stream_count = (
                    int(r["batch_departures"]),
                    int(r["stream_departures"]),
                )
                if (
                    min(batch_count, stream_count) < 0
                    or int(r["difference"]) != stream_count - batch_count
                    or (
                        r["exact_match"].lower()
                        != str(batch_count == stream_count).lower()
                    )
                ):
                    raise ValueError("invalid station comparison row")
            if any(
                sum(int(r[k]) for r in rows) != summary[k]
                for k in ("batch_departures", "stream_departures")
            ):
                raise ValueError("inconsistent comparison totals")
            record(
                "comparison",
                dict(local_date=local, percentage=100 * matched / len(rows)),
                summary_path,
                station_file,
            )


def build(
    root, run, destination, pass_id=None, day=None, dataset=None, project=PROJECT
):
    folder = root / identifier(run)
    replay = checked_manifest(folder, "replay")
    batch_id = identifier(replay["batch_run_id"]) if replay else run
    batch_dir = root / batch_id
    batch = checked_manifest(batch_dir, "batch")
    ingest = checked_manifest(batch_dir, "ingest")
    anchor = replay or batch or ingest
    population = anchor["dataset"] if anchor else dataset
    if population not in CLASSES or dataset and dataset != population:
        raise ValueError(
            f"dataset class {population!r} does not match request {dataset!r}"
        )
    for stage in (batch, ingest):
        if stage and (
            stage["checksums"] != anchor["checksums"]
            or (
                stage["dataset"] != population
                and (population, stage["dataset"]) != ("fault-injection", "fixture")
            )
        ):
            raise ValueError("mixed batch and replay provenance")
    if ingest and batch and ingest["dataset"] != batch["dataset"]:
        raise ValueError("mixed ingestion and batch datasets")
    selected = (
        folder / (identifier(pass_id) + ".json")
        if pass_id
        else one(folder.glob("bounded-*.json"), "bounded pass with --pass-id")
    )
    if selected and not selected.is_file():
        raise ValueError("missing selected bounded pass")
    bounded = checked_manifest(folder, selected.stem) if selected else None
    if bounded:
        if not replay or bounded["pass_id"] != selected.stem:
            raise ValueError("unlinked bounded pass")
        validate_pass(replay, bounded)
    pass_id = bounded["pass_id"] if bounded else None
    fields = {
        key: dict(
            status="NOT_RUN",
            value=None,
            units=units,
            sources=[],
            run_id=batch_id if i < 7 else run,
            pass_id=pass_id if i >= 8 else None,
        )
        for i, (key, units) in enumerate(METRICS.items())
    }

    def record(key, value, *sources, reason=None):
        fields[key].update(
            status="NOT_APPLICABLE" if reason else "MEASURED",
            value=value,
            sources=[str(p.relative_to(root)) for p in sources],
        )
        if reason:
            fields[key]["reason"] = reason

    destination.mkdir(parents=True, exist_ok=True)

    def copy(path):
        target = destination / path.relative_to(root)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
        return target

    for manifest, path in (
        (ingest, batch_dir / "ingest.json"),
        (batch, batch_dir / "batch.json"),
        (replay, folder / "replay.json"),
        (bounded, selected),
    ):
        if manifest:
            copy(path)
    batch_metrics(batch_dir, batch, ingest, population, record, copy)
    if replay and "acknowledged" in replay:
        week = date.fromisoformat(replay["week_start"])
        if (
            week.weekday()
            or week + timedelta(days=7)
            != date.fromisoformat(replay["week_end_exclusive"])
            or replay["acknowledged"] != 2 * replay["selected_trips"]
            or not 0 < replay["acknowledged"] <= span(replay["start"], replay["stop"])
        ):
            raise ValueError("incomplete replay week")
        record(
            "replay_week",
            {
                k: replay[k]
                for k in ("week_start", "week_end_exclusive", "acknowledged")
            },
            folder / "replay.json",
        )
    if bounded:
        stream = folder / pass_id
        stream_metrics(stream, bounded, selected, destination, root, record)
        comparison_metric(stream, day, replay, bounded, copy, record)
    compose = (project / "compose.yaml").read_text()
    declared_images = sorted(set(re.findall(r'BASE_IMAGE:\s*"([^"]+)"', compose)))
    metadata = dict(declared_compose_images=declared_images, stages={})
    for stage, manifest in (
        ("ingest", ingest),
        ("batch", batch),
        ("replay", replay),
        ("bounded", bounded),
    ):
        if manifest:
            metadata["stages"][stage] = {
                key: manifest[key]
                for key in (
                    "revision",
                    "settings",
                    "checksums",
                    "loaded_at",
                    "completed_at",
                    "application_id",
                    "job_id",
                    "start",
                    "stop",
                    "output_start",
                    "output_stop",
                )
                if key in manifest
            }
    report = dict(
        provenance=metadata,
        dataset=population,
        run_id=run,
        batch_run_id=batch_id,
        pass_id=pass_id,
        fields=fields,
    )
    dump(destination / "fingerprint.json", report)
    lines = [
        f"# Results fingerprint ({population})",
        "",
        "| Metric | Value | Units | Status | Evidence |",
        "|---|---|---|---|---|",
    ]
    for name, entry in fields.items():
        value = (
            json.dumps(entry["value"], ensure_ascii=False)
            if entry["value"] is not None
            else entry.get("reason", "—")
        )
        links = ", ".join(f"[{Path(p).name}]({p})" for p in entry["sources"])
        lines.append(
            f"| {name} | {value} | {entry['units']} | {entry['status']} | {links} |"
        )
    (destination / "fingerprint.md").write_text("\n".join(lines) + "\n")
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--reports-root", type=Path, default=Path("reports"))
    p.add_argument("--run-id", required=True)
    p.add_argument("--pass-id")
    p.add_argument("--local-date")
    p.add_argument("--dataset", choices=CLASSES)
    a = p.parse_args()
    parent = a.reports_root / identifier(a.run_id) / "evidence"
    parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=parent) as tmp:
        dest = Path(tmp) / "snapshot"
        build(a.reports_root, a.run_id, dest, a.pass_id, a.local_date, a.dataset)
        digest = hashlib.sha256()
        for file in sorted(p for p in dest.rglob("*") if p.is_file()):
            digest.update(
                str(file.relative_to(dest)).encode()
                + b"\0"
                + hashlib.sha256(file.read_bytes()).digest()
            )
        target = parent / digest.hexdigest()
        try:
            dest.rename(target)
        except OSError as error:
            if (
                error.errno not in (errno.ENOTEMPTY, errno.EEXIST)
                or not target.is_dir()
            ):
                raise
        print(target / "fingerprint.md")


if __name__ == "__main__":
    main()
