"""Validate lineage and select a disjoint grid from a completed all-station pass."""

import json
import re
from collections import Counter
from datetime import date, datetime, timedelta


def identifier(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value):
        raise ValueError("invalid run/pass identifier")
    return value


def grid(day, length, slide, bounds=None):
    if bounds is None:
        from common.time import day_bounds

        bounds = day_bounds(day)
    start, end = bounds
    if (
        min(length, slide) <= 0
        or length % slide
        or int(start.timestamp()) % (60 * slide)
    ):
        raise ValueError("window grid incompatible with local midnight")
    step = timedelta(minutes=length)
    if (end - start) % step:
        raise ValueError("windows cannot tile local day")
    return start, end, step


def span(start, stop):
    if not start or start.keys() != stop.keys():
        raise ValueError("partition coverage mismatch")
    if any(
        type(n) is not int or n < 0 for n in (*start.values(), *stop.values())
    ) or any(stop[p] < n for p, n in start.items()):
        raise ValueError("invalid offset bounds")
    return sum(stop[p] - n for p, n in start.items())


def validate_pass(replay, bounded):
    fields = ("run_id", "batch_run_id", "dataset", "checksums", "start", "stop")
    if any(replay[k] != bounded[k] for k in fields) or replay.get(
        "input_topic", "bike_events"
    ) != bounded.get("input_topic", "bike_events"):
        raise ValueError("bounded source differs from replay")
    if (
        bounded["mode"] != "bounded"
        or bounded["status"] != "FINISHED"
        or not bounded["job_id"]
        or bounded["exports"] != bounded["pass_id"]
    ):
        raise ValueError("a completed bounded export is required")
    n = span(replay["start"], replay["stop"])
    seen = bounded["input_readback"]
    if set(seen) != {"selected", "foreign", "malformed"} or len(
        replay["start"]
    ) != replay.get("partitions", len(replay["start"])):
        raise ValueError("incomplete partition or readback inventory")
    if (
        replay["acknowledged"] != 2 * replay["selected_trips"]
        or seen["selected"] != replay["acknowledged"]
        or min(seen.values()) < 0
        or sum(seen.values()) != n
    ):
        raise ValueError("incomplete replay or offset readback")
    for topic in ("station_demand", "bike_errors"):
        if topic not in bounded["counts"] or not 0 <= bounded["counts"][topic] <= span(
            bounded["output_start"][topic], bounded["output_stop"][topic]
        ):
            raise ValueError("incomplete sink coverage: " + topic)


def export_rows(folder, plan, topic):
    count = 0
    with (folder / identifier(plan["exports"]) / (topic + ".jsonl")).open() as f:
        for line in f:
            row = json.loads(line)
            if (row["run_id"], row["pass_id"]) != (plan["run_id"], plan["pass_id"]):
                raise ValueError("mixed export identities")
            count += 1
            yield row
    if count != plan["counts"][topic]:
        raise ValueError("partial export: " + topic)


def station_counts(rows, day, length, slide, bounds=None, replay_totals=None):
    start, end, step = grid(day, length, slide, bounds)
    counts = Counter()
    selected = set()
    contributions = 0
    for r in rows:
        t, u = (
            datetime.fromisoformat(r[k].replace("Z", "+00:00"))
            for k in ("window_start", "window_end")
        )
        if (
            u - t != step
            or t.utcoffset() != timedelta(0)
            or u.utcoffset() != timedelta(0)
            or t.microsecond
            or int(t.timestamp()) % (60 * slide)
            or "rank" in r
            or type(r["departures"]) is not int
            or r["departures"] <= 0
        ):
            raise ValueError("invalid all-station window")
        contributions += r["departures"]
        if start <= t and u <= end and (t - start) % step == timedelta(0):
            key = (r["station_id"], t)
            if key in selected:
                raise ValueError("duplicate exported station window")
            selected.add(key)
            counts[key[0]] += r["departures"]
    if replay_totals is not None:
        # Verify the whole pass before interpreting an absent station as a measured zero.
        # Each accepted start enters length/slide windows, including cross-day windows.
        trips, errors = replay_totals
        accepted, remainder = divmod(contributions, length // slide)
        if remainder or not trips - errors <= accepted <= trips:
            raise ValueError(
                "incomplete all-station window contributions across replay"
            )
    return dict(counts)


def require_population(n):
    if not n:
        raise ValueError("empty comparison population")


def load(root, run, chosen, day):
    folder = root / identifier(run)
    replay = json.loads((folder / "replay.json").read_text())
    candidates = (
        [folder / (identifier(chosen) + ".json")]
        if chosen
        else list(folder.glob("bounded-*.json"))
    )
    if len(candidates) != 1:
        raise ValueError("select one completed bounded pass with --pass-id")
    bounded = json.loads(candidates[0].read_text())
    batch = json.loads(
        (root / identifier(replay["batch_run_id"]) / "batch.json").read_text()
    )
    if (
        replay["stage"] != "replay"
        or batch["stage"] != "batch"
        or bounded["stage"] != bounded["pass_id"]
        or (
            batch["dataset"] != replay["dataset"]
            and replay["dataset"] != "fault-injection"
        )
        or run != replay["run_id"]
        or candidates[0].stem != bounded["pass_id"]
        or batch["run_id"] != replay["batch_run_id"]
        or batch["checksums"] != replay["checksums"]
    ):
        raise ValueError("input provenance mismatch")
    week = date.fromisoformat(replay["week_start"])
    if (
        week.weekday()
        or replay["timezone"] != "America/New_York"
        or date.fromisoformat(replay["week_end_exclusive"]) != week + timedelta(days=7)
        or not week <= day < week + timedelta(days=7)
    ):
        raise ValueError("comparison day outside replay coverage")
    validate_pass(replay, bounded)
    return folder, replay, bounded, batch
