import json
from pathlib import Path


def check(records, manifest):
    events = [r["value"] for r in records]
    keys = [
        (e["event_time"], e["event_type"] == "TRIP_END", e["ride_id"]) for e in events
    ]
    assert keys == sorted(keys)
    assert (
        len({e["event_id"] for e in events})
        == len(events)
        == 2 * manifest["selected_trips"]
    )
    assert all(r["key"] == r["value"]["station_id"] for r in records)
    assert len(records) == manifest["acknowledged"]
    assert all(
        manifest["start"][str(r["partition"])]
        <= r["offset"]
        < manifest["stop"][str(r["partition"])]
        for r in records
    )


def compare(base):
    results = []
    for mode in ["paced", "unpaced"]:
        folder = Path("reports") / (base + "-" + mode)
        manifest = json.loads((folder / "replay.json").read_text())
        records = json.loads((folder / "acknowledged.json").read_text())
        check(records, manifest)
        assert manifest["selected_trips"] == 3 and manifest["spillover_events"] == 2
        assert [r["value"]["ride_id"] for r in records] == list("abcbca")
        results.append(
            [{k: v for k, v in r["value"].items() if k != "run_id"} for r in records]
        )
    assert results[0] == results[1]


if __name__ == "__main__":
    import sys

    compare(sys.argv[1])
