import csv
import json
import unittest
import tempfile
from datetime import date
from pathlib import Path

from reconcile.inputs import (
    export_rows,
    grid,
    station_counts,
    validate_pass,
    require_population,
)

D = date(2025, 7, 8)


class ComparisonTests(unittest.TestCase):
    def test_day_grid(self):
        self.assertEqual(grid(D, 15, 5)[0].hour, 4)
        for day, n in [(D, 96), (date(2025, 3, 9), 92), (date(2025, 11, 2), 100)]:
            start, end, step = grid(day, 15, 5)
            self.assertEqual((end - start) // step, n)
        for length, slide in [(14, 5), (7, 7), (15, 0)]:
            with self.assertRaises(ValueError):
                grid(D, length, slide)

    def test_overlap(self):
        rows = [
            dict(
                station_id="F",
                departures=1,
                window_start=f"2025-07-08T12:{i:02d}:00Z",
                window_end=f"2025-07-08T12:{i + 15:02d}:00Z",
            )
            for i in (0, 5, 10)
        ]
        self.assertEqual(station_counts(rows, D, 15, 5), {"F": 1})
        with self.assertRaises(ValueError):
            require_population(0)

    def test_missing_terminal_windows(self):
        with self.assertRaisesRegex(ValueError, "incomplete all-station"):
            station_counts([], D, 15, 5, replay_totals=(21, 1))

    def test_midnight_half_open_selection(self):
        rows = [
            dict(station_id="A", departures=1, window_start=s, window_end=e)
            for s, e in [
                ("2025-07-08T03:45:00Z", "2025-07-08T04:00:00Z"),
                ("2025-07-08T04:00:00Z", "2025-07-08T04:15:00Z"),
                ("2025-07-09T03:45:00Z", "2025-07-09T04:00:00Z"),
                ("2025-07-09T04:00:00Z", "2025-07-09T04:15:00Z"),
            ]
        ]
        self.assertEqual(station_counts(rows, D, 15, 5), {"A": 2})
        with self.assertRaisesRegex(ValueError, "all-station"):
            station_counts([dict(rows[1], rank=1)], D, 15, 5)

    def test_export_truncation_and_pass_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            target = folder / "bounded-one"
            target.mkdir()
            plan = dict(
                run_id="one",
                pass_id=target.name,
                exports=target.name,
                counts={"station_demand": 1},
            )
            path = target / "station_demand.jsonl"
            path.touch()
            with self.assertRaisesRegex(ValueError, "partial export"):
                list(export_rows(folder, plan, "station_demand"))
            path.write_text(json.dumps(dict(run_id="two", pass_id=target.name)) + "\n")
            with self.assertRaisesRegex(ValueError, "mixed export"):
                list(export_rows(folder, plan, "station_demand"))

    def test_partial_pass(self):
        r = dict(
            run_id="r",
            batch_run_id="b",
            dataset="fixture",
            checksums={"x": "y"},
            start={"0": 2},
            stop={"0": 4},
            acknowledged=2,
            selected_trips=1,
        )
        b = dict(
            r,
            mode="bounded",
            status="FINISHED",
            pass_id="bounded-x",
            exports="bounded-x",
            job_id="j",
            input_readback=dict(selected=2, foreign=0, malformed=0),
            counts={"station_demand": 1, "bike_errors": 0},
            output_start={t: {"0": 0} for t in ("station_demand", "bike_errors")},
            output_stop={"station_demand": {"0": 1}, "bike_errors": {"0": 0}},
        )
        validate_pass(r, b)
        for change in [
            dict(stop={"0": 3}),
            dict(status="RUNNING"),
            dict(counts={"station_demand_top5": 1}),
            dict(input_readback=dict(selected=1, foreign=0, malformed=0)),
        ]:
            with self.assertRaises(ValueError):
                validate_pass(r, dict(b, **change))


def check_report(folder, scenario):
    with Path("tests/fixtures/reconcile/expected.csv").open() as f:
        expected = list(csv.DictReader(f))
    with (folder / "stations.csv").open() as f:
        rows = list(csv.DictReader(f))
    assert [
        (
            r["station_id"],
            int(r["batch_departures"]),
            int(r["stream_departures"]),
            int(r["difference"]),
        )
        for r in rows
    ] == [
        (
            r["station_id"],
            int(r["batch"]),
            int(r[scenario]),
            int(r[scenario]) - int(r["batch"]),
        )
        for r in expected
    ]
    summary = json.loads((folder / "summary.json").read_text())
    matched = 6 if scenario == "complete" else 5
    assert summary["matched"] == matched and summary["compared"] == 6
    assert abs(summary["exact_percentage"] - 100 * matched / 6) < 1e-10
    assert summary["batch_departures"] == 21
    assert summary["stream_departures"] == (21 if scenario == "complete" else 20)
    assert sum(r["exact_match"] == "True" for r in rows) == matched
    assert summary["intervals"] == 96
    assert (folder / "busiest-ten.csv").read_bytes() == (
        folder / "stations.csv"
    ).read_bytes()
    causes = json.loads((folder / "discrepancies.json").read_text())
    if scenario == "late":
        assert (
            len(causes) == 1
            and causes[0]["station_id"] == "F"
            and causes[0]["unexplained_difference"] == 0
        )
        assert causes[0]["late_starts"][0]["event_id"] == "F0:TRIP_START"
    else:
        assert causes == []


if __name__ == "__main__":
    import sys

    if len(sys.argv) == 3:
        check_report(Path(sys.argv[1]), sys.argv[2])
    else:
        unittest.main()
