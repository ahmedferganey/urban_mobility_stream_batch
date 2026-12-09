"""Run with PYTHONPATH=src python3 tests/integration/test_reporting.py."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

from reporting.evidence import build
from reporting.package import assemble, validate_zip

ROOT = Path(__file__).resolve().parents[2]
RUN = "c1-july08-complete"


class ReportingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.root = self.work / "reports"
        shutil.copytree(ROOT / "reports/fixture-reconcile", self.root)
        self.folder = self.root / RUN
        self.plan = next(self.folder.glob("bounded-*.json"))
        self.stream = self.plan.with_suffix("")

    def report(self):
        return build(self.root, RUN, self.work / "export")["fields"]

    def test_zero_missing_and_reconciliation(self):
        fields = self.report()
        self.assertEqual(len(fields), 11)
        self.assertEqual(fields["raw_bytes"]["status"], "NOT_RUN")
        self.assertIsNone(fields["raw_bytes"]["value"])
        self.assertEqual(fields["drain_alerts"]["value"], 0)
        self.assertEqual(fields["drain_alerts"]["status"], "MEASURED")
        self.assertEqual(fields["comparison"]["value"]["percentage"], 100)
        self.assertEqual(fields["replay_week"]["value"]["acknowledged"], 42)

    def test_missing_sink(self):
        (self.stream / "bike_alerts.jsonl").unlink()
        self.assertEqual(self.report()["overdue_alerts"]["status"], "NOT_RUN")

    def test_duplicate_and_conflicting_delivery(self):
        path = self.stream / "station_demand.jsonl"
        first = path.read_text().splitlines()[0]
        with path.open("a") as f:
            f.write(first + "\n")
        self.report()
        target = self.work / "export" / path.relative_to(self.root)
        self.assertEqual(len(target.read_text().splitlines()), 18)
        with path.open("a") as f:
            f.write(json.dumps(dict(json.loads(first), departures=100)) + "\n")
        with self.assertRaises(ValueError):
            self.report()

    def test_mixed_pass(self):
        path = self.stream / "station_demand.jsonl"
        row = json.loads(path.read_text().splitlines()[0])
        path.write_text(json.dumps(dict(row, pass_id="bounded-other")) + "\n")
        with self.assertRaises(ValueError):
            self.report()

    def test_incomplete_offsets_cannot_prove_zero(self):
        plan = json.loads(self.plan.read_text())
        plan["input_readback"]["selected"] -= 1
        self.plan.write_text(json.dumps(plan))
        with self.assertRaisesRegex(ValueError, "incomplete replay"):
            self.report()

    def test_comparison_from_another_pass(self):
        path = next(self.stream.glob("reconcile-*/summary.json"))
        path.write_text(
            json.dumps(dict(json.loads(path.read_text()), pass_id="bounded-other"))
        )
        with self.assertRaisesRegex(ValueError, "mixed comparison"):
            self.report()

    def test_fixture_cannot_ship(self):
        with self.assertRaisesRegex(ValueError, "assignment"):
            assemble(ROOT, self.root, RUN, self.work / "submission.zip")
        self.assertFalse((self.work / "submission.zip").exists())

    def test_missing_zip_components(self):
        archive = self.work / "incomplete.zip"
        with ZipFile(archive, "w") as z:
            z.writestr("docs/deployment.md", "Deployment")
        with self.assertRaises(ValueError):
            validate_zip(archive)

    def test_historical_fixture_and_absent_category(self):
        batch = self.root / "fixture-batch"
        shutil.copytree(
            ROOT / "reports/fixture-batch",
            batch,
            ignore=shutil.ignore_patterns("attempts"),
        )
        fields = build(self.root, batch.name, self.work / "export")["fields"]
        for key, value in {
            "raw_bytes": 962,
            "raw_rows": 9,
            "kept_rows": 4,
            "distinct_start_stations": 2,
            "first_drain_station": "A",
            "electric_member_p90": 1440,
        }.items():
            self.assertEqual(fields[key]["value"], value)
        self.assertEqual(
            fields["busiest_route"]["value"], dict(start="A", end="B", trips=2)
        )
        self.assertEqual(fields["overdue_alerts"]["status"], "NOT_RUN")
        bikes = batch / "bikes.csv"
        bikes.write_text(
            bikes.read_text().replace("electric_bike,member", "electric_bike,casual")
        )
        absent = build(self.root, batch.name, self.work / "absent")["fields"][
            "electric_member_p90"
        ]
        self.assertEqual(absent["status"], "NOT_APPLICABLE")
        self.assertTrue(absent["reason"])

    def test_missing_assignment(self):
        fields = build(
            self.root, "unexecuted", self.work / "pending", dataset="assignment"
        )["fields"]
        self.assertTrue(all(f["status"] == "NOT_RUN" for f in fields.values()))

    def test_alert_redelivery(self):
        saved = next(
            (ROOT / "reports/fixture-stream/recovery").glob(
                "bounded-*/bike_alerts.jsonl"
            )
        )
        alerts = [
            dict(json.loads(line), run_id=RUN, pass_id=self.stream.name)
            for line in saved.read_text().splitlines()
        ]
        (self.stream / "bike_alerts.jsonl").write_text(
            "".join(json.dumps(r) + "\n" for r in [*alerts, *alerts])
        )
        plan = json.loads(self.plan.read_text())
        plan["counts"]["bike_alerts"] = 4
        plan["output_stop"]["bike_alerts"]["0"] = (
            plan["output_start"]["bike_alerts"]["0"] + 8
        )
        self.plan.write_text(json.dumps(plan))
        fields = self.report()
        self.assertEqual(
            [fields[k]["value"] for k in ("drain_alerts", "overdue_alerts")], [2, 2]
        )

    def test_archive_round_trip_and_each_component(self):
        # Synthetic assignment-shaped manifests exist only in this temporary directory.
        # The saved fixture directories remain read-only test inputs.
        from reporting.package import runtime_files, DOCS, SCREENS
        from reporting.evidence import TABLES

        project = self.work / "project"
        batch = self.root / "c1-july08-batch"

        def put(path, data):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(data))

        parts = []
        for month in range(1, 8):
            archive = f"2025{month:02d}-citibike-tripdata.zip"
            parts.append(
                dict(
                    source=f"{month:02d}/trips.csv",
                    archive=archive,
                    rows=3,
                    bytes=250,
                    sha256=f"{month:064x}",
                )
            )
        checksums = {p["source"]: p["sha256"] for p in parts}
        for path in [
            batch / "batch.json",
            self.folder / "replay.json",
            self.plan,
            next(self.stream.glob("reconcile-*/summary.json")),
        ]:
            data = dict(
                json.loads(path.read_text()), dataset="assignment", checksums=checksums
            )
            put(path, data)
        data = json.loads((batch / "batch.json").read_text())
        data.update(
            kept=21,
            raw=21,
            distinct_start_stations=6,
            outputs={k: "hdfs://test/" + k for k in TABLES},
        )
        put(batch / "batch.json", data)
        put(
            batch / "ingest.json",
            dict(
                stage="ingest",
                dataset="assignment",
                run_id=batch.name,
                parts=parts,
                checksums=checksums,
                rows=21,
                bytes=1750,
                archives={p["archive"]: {} for p in parts},
            ),
        )
        for table in TABLES:
            shutil.copyfile(
                ROOT / "reports/fixture-batch" / (table + ".csv"),
                batch / (table + ".csv"),
            )
        for name in (
            runtime_files() | DOCS | SCREENS | {"docs/submission/presentation.pdf"}
        ):
            target = project / name
            target.parent.mkdir(parents=True, exist_ok=True)
            if name in runtime_files():
                shutil.copyfile(ROOT / name, target)
            elif name in SCREENS:
                import base64

                target.write_bytes(
                    base64.b64decode(
                        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+j2XcAAAAASUVORK5CYII="
                    )
                )
            else:
                target.write_text(
                    "%PDF-1.4 temporary presentation"
                    if name.endswith(".pdf")
                    else "Temporary test component"
                )
        archive = self.work / "test-only.zip"
        assemble(project, self.root, RUN, archive)
        self.assertGreater(validate_zip(archive), 20)
        for missing in (
            "docs/deployment.md",
            "docs/submission/screenshots/flink.png",
            "src/reconcile/job.py",
            "results/fingerprint.md",
            "docs/submission/presentation.pdf",
            "docs/submission/contributions.md",
        ):
            damaged = self.work / "missing.zip"
            with ZipFile(archive) as src, ZipFile(damaged, "w") as dest:
                for name in src.namelist():
                    if name != missing:
                        dest.writestr(name, src.read(name))
            with self.subTest(missing=missing), self.assertRaises(ValueError):
                validate_zip(damaged)


if __name__ == "__main__":
    unittest.main()
