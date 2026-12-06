import tempfile
import unittest
from datetime import date
from pathlib import Path

from common.config import settings
from common.time import instant, day_bounds
from common.runs import publish
from common.schemas import unique


class FoundationTests(unittest.TestCase):
    def test_settings(self):
        env = {"BIKE_STREAM_OVERDUE_MINUTES": "90"}
        self.assertEqual(settings(env=env)["stream"]["overdue_minutes"], 90)
        self.assertEqual(
            settings({"stream.overdue_minutes": 60}, env)["stream"]["overdue_minutes"],
            60,
        )
        with self.assertRaises(ValueError):
            settings({"replay.week_start": "2025-07-08"})

    def test_time(self):
        for wall in ("2025-11-02T01:30", "2025-03-09T02:30"):
            with self.assertRaises(ValueError):
                instant(wall)
        a, b = day_bounds(date(2025, 3, 9))
        self.assertEqual((b - a).total_seconds(), 23 * 3600)

    def test_identity(self):
        self.assertEqual(list(unique([("a", 1), ("a", 1)])), [1])
        with self.assertRaises(ValueError):
            list(unique([("a", 1), ("a", 2)]))

    def test_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata = dict(
                dataset="fixture", revision="abc", settings={}, checksums={}
            )
            path = publish(root, "run1", "load", metadata)
            self.assertEqual(publish(root, "run1", "load", metadata), path)
            with self.assertRaises(ValueError):
                publish(root, "run1", "load", dict(metadata, revision="other"))
            with self.assertRaises(ValueError):
                publish(root, "../x", "load", metadata)

    def test_pass_isolation(self):
        from common.schemas import identity

        row = dict(schema_version=1, run_id="r", pass_id="live", alert_id="episode")
        self.assertNotEqual(
            identity(row, "alert"), identity(dict(row, pass_id="bounded"), "alert")
        )

    def test_atomic_writers(self):
        from concurrent.futures import ThreadPoolExecutor

        with tempfile.TemporaryDirectory() as tmp:

            def write(revision):
                try:
                    publish(
                        tmp,
                        "fixture",
                        "smoke",
                        dict(
                            dataset="fixture",
                            revision=revision,
                            settings={},
                            checksums={},
                        ),
                    )
                    return 1
                except ValueError:
                    return 0

            with ThreadPoolExecutor(max_workers=4) as pool:
                self.assertEqual(sum(pool.map(write, "abcd")), 1)

    def test_failed_stage_can_retry(self):
        from common.runs import stage_attempt

        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(RuntimeError):
                with stage_attempt(tmp, "r", "load") as failed:
                    with self.assertRaises(BlockingIOError):
                        with stage_attempt(tmp, "r", "load"):
                            pass
                    raise RuntimeError("failed readback")
            self.assertEqual((failed / "failure.txt").read_text(), "failed readback")
            with stage_attempt(tmp, "r", "load") as retry:
                self.assertNotEqual(failed, retry)

    def test_kafka_station_key(self):
        from common.schemas import validate_event

        event = dict(
            schema_version=1,
            run_id="r",
            ride_id="7",
            event_type="TRIP_END",
            event_id="7:TRIP_END",
            station_id="001",
            rideable_type="classic_bike",
            member_casual="member",
            event_time="2025-07-08T14:00:00Z",
        )
        validate_event(event, b"001")
        with self.assertRaises(ValueError):
            validate_event(event, b"1")
