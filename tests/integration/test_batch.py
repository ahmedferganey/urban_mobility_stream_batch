"""Compare the persisted A1–A6 outputs in the batch fixture evidence directory."""

import json
from datetime import date, timedelta
import math
from pathlib import Path


def measured(folder):
    import csv

    def rows(name):
        with (folder / (name + ".csv")).open() as f:
            return list(csv.DictReader(f))

    q = rows("quality")
    clean = rows("clean")
    daily = rows("daily")
    hourly = rows("demand")
    days = {(date(2025, 1, 1) + timedelta(days=i)).isoformat() for i in range(212)}
    assert len(daily) == 636
    assert {(r["station"], r["day"]) for r in daily} == {
        (station, day) for station in ("A", "B", "C") for day in days
    }
    assert all(
        int(r["net"]) == int(r["arrivals"]) - int(r["departures"]) for r in daily
    )
    assert (
        len(hourly) == 48
        and len({(r["is_weekend"], r["hour_of_day"]) for r in hourly}) == 48
    )
    result = {
        k: {r["rule"]: int(r["count"]) for r in q if r["kind"] == k}
        for k in ("independent", "exclusive")
    }
    result.update({r["rule"]: int(r["count"]) for r in q if r["kind"] == "total"})
    assert all(
        math.isclose(
            float(r["speed_kmh"]),
            float(r["distance_km"]) * 60 / float(r["duration_min"]),
        )
        for r in clean
    )
    result["clean"] = {
        r["ride_id"]: [float(r["duration_min"]), float(r["distance_km"])] for r in clean
    }
    result["active_days"] = [
        [r["station"], r["day"], int(r["departures"]), int(r["arrivals"])]
        for r in daily
        if int(r["departures"]) + int(r["arrivals"])
    ]
    for name in ("drains", "fills"):
        result[name] = [r["station"] for r in rows(name)]
    result["net"] = {
        r["station"]: float(r["average_daily_net"]) * 212 for r in rows("drains")
    }
    result["demand"] = [
        [
            r["is_weekend"] == "True",
            int(r["hour_of_day"]),
            int(r["member"]),
            int(r["casual"]),
        ]
        for r in hourly
        if int(r["member"]) + int(r["casual"])
    ]
    peaks = rows("peaks")
    result["peaks"] = sorted(
        [
            [
                r["is_weekend"] == "True",
                r["segment"],
                int(r["peak_hour"]),
                int(r["trips"]),
            ]
            for r in peaks
        ],
        key=lambda row: (row[0], row[1] == "casual"),
    )
    assert json.loads(
        next(
            r for r in peaks if r["is_weekend"] == "True" and r["segment"] == "casual"
        )["tied_hours"]
    ) == [9, 23]
    result["routes"] = [
        [r["start_station_id"], r["end_station_id"], int(r["count"])]
        for r in rows("routes")
    ]
    result["destinations"] = [
        [
            r["start_station_id"],
            r["end_station_id"],
            int(r["origin_rank"]),
            int(r["rank"]),
        ]
        for r in rows("destinations")
    ]
    result["bikes"] = [
        [
            r["rideable_type"],
            r["member_casual"],
            int(r["trips"]),
            *[
                float(r[k])
                for k in ("mean_minutes", "median_minutes", "mean_km", "p90_minutes")
            ],
        ]
        for r in rows("bikes")
    ]
    return result


def verify(folder):
    expected = json.loads(Path("tests/fixtures/batch/expected.json").read_text())
    actual = measured(folder)
    (folder / "actual.json").write_text(json.dumps(actual, indent=2) + "\n")

    def compare(a, b, path):
        if isinstance(b, dict):
            assert a.keys() == b.keys(), path
            for k in b:
                compare(a[k], b[k], f"{path}.{k}")
        elif isinstance(b, list):
            assert len(a) == len(b), path
            for i, (x, y) in enumerate(zip(a, b)):
                compare(x, y, f"{path}[{i}]")
        elif isinstance(b, (int, float)) and not isinstance(b, bool):
            assert math.isclose(a, b, abs_tol=1e-9), (path, a, b)
        else:
            assert a == b, (path, a, b)

    compare(actual, expected, "batch")
    manifest = json.loads((folder / "batch.json").read_text())
    source = json.loads((folder / "ingest.json").read_text())
    assert manifest["dataset"] == source["dataset"] == "fixture"
    assert manifest["checksums"] == source["checksums"]
    assert manifest["raw"] == source["rows"] == actual["raw"]
    assert manifest["kept"] == actual["kept"]
    assert manifest["spark_master"].startswith("spark://")
    assert set(manifest["outputs"]) == {
        "clean", "daily", "drains", "fills", "demand", "peaks", "routes",
        "destinations", "bikes", "quality"
    }
    assert all(path.startswith("hdfs://") for path in manifest["outputs"].values())


if __name__ == "__main__":
    import sys

    verify(Path(sys.argv[1]))
