"""Ordered delivery groups for the controlled failure and uninterrupted control."""

from datetime import datetime, timedelta, timezone

ORIGIN = datetime(2025, 7, 13, 23, 0, tzinfo=timezone.utc)


def stamp(minutes):
    return (
        (ORIGIN + timedelta(minutes=minutes))
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )


def event(run, ride, station, minute, kind):
    return dict(
        schema_version=1,
        run_id=run,
        ride_id=ride,
        event_type=kind,
        event_id=f"{ride}:{kind}",
        event_time=stamp(minute),
        station_id=station,
        member_casual="member",
        rideable_type="classic_bike",
    )


def groups(run):
    before, after = [], []
    for station, n in zip("ABCDEF", [10, 5, 4, 3, 2, 1]):
        for i in range(n):
            ride = f"{station}{i}"
            start = event(run, ride, station, 1, "TRIP_START")
            duration = {"A0": None, "A1": 119, "A2": 120, "A3": 121, "F0": 0.1}.get(
                ride, 1
            )
            end = event(run, ride, "Z", 1 + duration, "TRIP_END") if duration else None
            if ride == "F0":
                before.extend([end, start, start.copy()])
            else:
                before.append(start)
                if end:
                    (after if duration > 8 else before).append(end)
    before.append(event(run, "clock1", "Z", 8, "TRIP_END"))
    after.extend(
        [
            event(run, "cross", "A", 9, "TRIP_START"),
            event(run, "cross", "Z", 10, "TRIP_END"),
            event(run, "arrival", "A", 40, "TRIP_END"),
        ]
    )
    for i in range(11):
        ride = f"again{i}"
        after.extend(
            [
                event(run, ride, "A", 41, "TRIP_START"),
                event(run, ride, "Z", 42, "TRIP_END"),
            ]
        )
    after.append(event(run, "clock2", "Z", 190, "TRIP_END"))
    before.sort(key=lambda e: e["event_time"] if e["ride_id"] != "F0" else stamp(1))
    return before, sorted(after, key=lambda e: e["event_time"])
