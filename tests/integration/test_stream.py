import json
from pathlib import Path

SCENARIOS = json.loads(Path("tests/fixtures/stream/scenarios.json").read_text())


def check_windows(records, start, expected):
    rows = [r for r in records if r["window_start"] == start]
    assert {r["station_id"]: r["departures"] for r in rows} == expected


def check_alerts(records, drains, overdue):
    assert sorted(
        r["station_id"] for r in records if r["alert_type"] == "DRAIN_ALERT"
    ) == sorted(drains)
    assert sorted(
        r["ride_id"] for r in records if r["alert_type"] == "OVERDUE_TRIP"
    ) == sorted(overdue)


def check_outputs(folder, live, bounded):
    from datetime import datetime, timedelta, timezone

    origin = datetime(2025, 7, 13, 23, tzinfo=timezone.utc)

    def stamp(minute):
        return (
            (origin + timedelta(minutes=minute))
            .isoformat(timespec="microseconds")
            .replace("+00:00", "Z")
        )

    counts = {}
    expected_windows = {}
    for topic in [
        "station_demand",
        "station_demand_top5",
        "bike_alerts",
        "bike_errors",
    ]:

        def rows(plan):
            records = [
                json.loads(s)
                for s in (folder / plan["pass_id"] / (topic + ".jsonl"))
                .read_text()
                .splitlines()
            ]
            return [
                {k: v for k, v in r.items() if k not in ("pass_id", "watermark")}
                for r in records
            ]

        a, b = rows(live), rows(bounded)
        if topic == "bike_errors":
            assert sorted(r["reason"] for r in a) == [
                "Kafka key disagrees with event station",
                "late",
            ]
            a = [r for r in a if r["reason"] != "late"]
            assert len(b) == 1
        assert sorted(json.dumps(r, sort_keys=True) for r in a) == sorted(
            json.dumps(r, sort_keys=True) for r in b
        ), topic
        counts[topic] = len(b)
        if topic == "station_demand":
            check_windows(b, stamp(0), SCENARIOS["demand"]["departures"])
            expected = expected_windows
            for minute, departures in [
                (1, dict(zip("ABCDEF", [10, 5, 4, 3, 2, 1]))),
                (9, {"A": 1}),
                (41, {"A": 11}),
            ]:
                for window in range(minute // 5 * 5 - 10, minute // 5 * 5 + 1, 5):
                    for station, n in departures.items():
                        key = (stamp(window), stamp(window + 15), station)
                        expected[key] = expected.get(key, 0) + n
            measured = {
                (r["window_start"], r["window_end"], r["station_id"]): r["departures"]
                for r in b
            }
            assert measured == expected
            assert sum(measured.values()) == 37 * 3
        if topic == "station_demand_top5":
            by_window = {}
            for (start, end, station), departures in expected_windows.items():
                by_window.setdefault((start, end), []).append((station, departures))
            expected_ranks = sorted(
                (start, end, rank, station, departures)
                for (start, end), stations in by_window.items()
                for rank, (station, departures) in enumerate(
                    sorted(stations, key=lambda item: (-item[1], item[0]))[:5], 1
                )
            )
            assert sorted(
                (r["window_start"], r["window_end"], r["rank"], r["station_id"], r["departures"])
                for r in b
            ) == expected_ranks
            ranked = sorted(
                (r for r in b if r["window_start"] == stamp(0)), key=lambda r: r["rank"]
            )
            assert [r["station_id"] for r in ranked] == SCENARIOS["demand"]["top5"]
        if topic == "bike_alerts":
            check_alerts(b, ["A", "A"], ["A0", "A3"])
            assert sorted(
                (r["event_time"], r["net_flow"])
                for r in b
                if r["alert_type"] == "DRAIN_ALERT"
            ) == [(stamp(9), -11), (stamp(70), -11)]
            assert {r["deadline"] for r in b if r["alert_type"] == "OVERDUE_TRIP"} == {
                stamp(121)
            }
    return counts
