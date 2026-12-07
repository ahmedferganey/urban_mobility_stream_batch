"""Export globally ordered event partitions from one immutable cleaned batch."""

import argparse
import gzip
import json
import os
from datetime import date, timedelta
from pathlib import Path
from uuid import uuid4
from pyspark.sql import functions as F
from batch.storage import session, REPORTS
from common.runs import stage_attempt


def main():
    parser = argparse.ArgumentParser()
    for name in ("run-id", "batch-run-id", "week-start"):
        parser.add_argument("--" + name, required=True)
    a = parser.parse_args()
    week = date.fromisoformat(a.week_start)
    if week.weekday() or not date(2025, 1, 1) <= week <= date(2025, 7, 25):
        raise ValueError("week must be a full Monday–Sunday within assignment scope")
    with stage_attempt(REPORTS, a.run_id, "replay-export"):
        batch = json.loads((REPORTS / a.batch_run_id / "batch.json").read_text())
        spark = session("export-week")
        clean = spark.read.parquet(batch["outputs"]["clean"]).where(
            (F.col("trip_date") >= week)
            & (F.col("trip_date") < week + timedelta(days=7))
        )
        counts = clean.agg(F.count("*"), F.countDistinct("ride_id")).first()
        if not counts[0] or counts[0] != counts[1]:
            raise ValueError("empty or ambiguous replay cohort")

        def side(prefix, stamp, kind):
            return clean.select(
                "ride_id",
                "rideable_type",
                "member_casual",
                F.col(prefix + "_station_id").alias("station_id"),
                F.date_format(stamp, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias(
                    "event_time"
                ),
                F.lit(kind).alias("event_type"),
            )

        pairs = side("start", "started_at_utc", "TRIP_START").unionByName(
            side("end", "ended_at_utc", "TRIP_END")
        )
        order = ["event_time", F.desc("event_type"), "ride_id"]
        ordered = pairs.repartitionByRange(32, *order).sortWithinPartitions(*order)
        path = Path("/cache/replay") / a.run_id
        path.mkdir(parents=True, exist_ok=True)
        temp = path / (uuid4().hex + ".gz")
        with gzip.open(temp, "wt") as out:
            for row in ordered.toLocalIterator():
                e = row.asDict()
                e.update(
                    schema_version=1,
                    run_id=a.run_id,
                    event_id=e["ride_id"] + ":" + e["event_type"],
                )
                out.write(json.dumps(e) + "\n")
        os.replace(temp, path / "events.gz")
        (path / "export.json").write_text(
            json.dumps(
                dict(
                    batch_run_id=a.batch_run_id,
                    selected_trips=counts[0],
                    week_start=a.week_start,
                    checksums=batch["checksums"],
                    dataset=batch["dataset"],
                )
            )
        )
        spark.stop()


if __name__ == "__main__":
    main()
