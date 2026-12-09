"""Compare two actual bounded-pass exports with the three-ride demo predictions."""

import json
import sys
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

PREDICTIONS = (
    Path(__file__).resolve().parents[2] / "reports/fixture-demo/predictions.json"
)


def read(path):
    return json.loads(path.read_text())


def check_demo(folder):
    predicted = read(PREDICTIONS)
    replay = read(folder / "replay.json")
    records = read(folder / "acknowledged.json")
    assert len(records) == replay["acknowledged"] == predicted["input_events"]
    assert replay["dataset"] == "fixture"
    offsets = [(r["partition"], r["offset"]) for r in records]
    assert offsets == [
        (int(p), offset)
        for p in replay["start"]
        for offset in range(replay["start"][p], replay["stop"][p])
    ]
    trips = {}
    departures = Counter()
    expected_windows = Counter()
    for record in records:
        e = record["value"]
        assert e["run_id"] == replay["run_id"] and e["station_id"] == record["key"]
        t = datetime.fromisoformat(e["event_time"].replace("Z", "+00:00"))
        trips.setdefault(e["ride_id"], {})[e["event_type"]] = t
        if e["event_type"] == "TRIP_START":
            station = e["station_id"]
            departures[station] += 1
            last = t.replace(minute=t.minute // 5 * 5, second=0, microsecond=0)
            for lag in (0, 5, 10):
                start = last - timedelta(minutes=lag)
                expected_windows[station, start, start + timedelta(minutes=15)] += 1
    assert departures == predicted["departures_by_station"]
    assert {
        r: (t["TRIP_END"] - t["TRIP_START"]).total_seconds() / 60
        for r, t in trips.items()
    } == predicted["selected_ride_minutes"]

    plans = sorted(
        (read(p) for p in folder.glob("bounded-*.json")),
        key=lambda p: p["completed_at"],
    )
    assert (
        len(plans) == 2
        and plans[0]["job_id"] != plans[1]["job_id"]
        and plans[0]["pass_id"] != plans[1]["pass_id"]
    )
    assert plans[1]["settings"] == dict(plans[0]["settings"], overdue_minutes=2)
    result = []
    for plan, prediction in zip(plans, predicted["runs"]):
        assert plan["status"] == "FINISHED" and plan["mode"] == "bounded"
        assert plan["exports"] == plan["pass_id"] and plan["dataset"] == "fixture"
        assert plan.get("input_topic", "bike_events") == replay.get(
            "input_topic", "bike_events"
        )
        assert all(
            plan[k] == replay[k]
            for k in ("run_id", "batch_run_id", "checksums", "start", "stop")
        )
        assert plan["input_readback"] == dict(
            selected=len(records), foreign=0, malformed=0
        )
        assert plan["settings"]["overdue_minutes"] == prediction["overdue_minutes"]

        def rows(topic):
            path = folder / plan["exports"] / (topic + ".jsonl")
            data = [json.loads(line) for line in path.read_text().splitlines()]
            assert len(data) == plan["counts"][topic]
            assert all(
                r["pass_id"] == plan["pass_id"] and r["run_id"] == plan["run_id"]
                for r in data
            )
            return data

        alerts = rows("bike_alerts")
        assert [a["ride_id"] for a in alerts] == prediction["overdue_rides"]
        assert all(
            a["alert_type"] == "OVERDUE_TRIP"
            and a["deadline"] == predicted["changed_deadline_utc"]
            for a in alerts
        )
        assert not rows("bike_errors")
        demand = rows("station_demand")
        measured = {
            (
                r["station_id"],
                datetime.fromisoformat(r["window_start"].replace("Z", "+00:00")),
                datetime.fromisoformat(r["window_end"].replace("Z", "+00:00")),
            ): r["departures"]
            for r in demand
        }
        assert len(measured) == len(demand) and measured == expected_windows
        assert sum(measured.values()) == predicted["overlapping_window_contributions"]
        result.append(
            dict(
                pass_id=plan["pass_id"],
                job_id=plan["job_id"],
                settings=plan["settings"],
                alerts=alerts,
                unique_input_departures=sum(departures.values()),
                departures_by_station=dict(departures),
                station_window_rows=len(demand),
                window_contributions=sum(measured.values()),
            )
        )
    return dict(
        run_id=replay["run_id"],
        batch_run_id=replay["batch_run_id"],
        topic=plans[0]["input_topic"],
        start=replay["start"],
        stop=replay["stop"],
        acknowledged=len(records),
        passes=result,
    )


if __name__ == "__main__":
    print(json.dumps(check_demo(Path(sys.argv[1])), indent=2))
