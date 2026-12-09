"""Compare station-level departure counts for one calendar day and bounded pass."""

import argparse
import csv
import json
from collections import defaultdict
from datetime import date, datetime, timezone

from pyspark.sql import functions as F
from batch.storage import REPORTS, REVISION, session
from common.runs import stage_attempt
from reconcile.inputs import export_rows, grid, load, require_population, station_counts


def late_evidence(clean, errors):
    # Correlate by ride ID as well as station key; an end cannot explain a missing start.
    by_ride = defaultdict(list)
    for row in errors:
        if row["reason"] == "late" and (row.get("event_id") or "").endswith(
            ":TRIP_START"
        ):
            by_ride[row["event_id"][: -len(":TRIP_START")]].append(row)
    evidence = defaultdict(list)
    if by_ride:
        for trip in (
            clean.where(F.col("ride_id").isin(list(by_ride)))
            .select("ride_id", "start_station_id")
            .distinct()
            .toLocalIterator()
        ):
            for audit in by_ride[trip.ride_id]:
                if audit["source_key_hex"] == trip.start_station_id.encode().hex():
                    evidence[trip.start_station_id].append(audit)
                    break
    return evidence


def store_csv(path, rows):
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--pass-id")
    parser.add_argument("--local-date", required=True, type=date.fromisoformat)
    a = parser.parse_args()
    folder, replay, plan, batch = load(REPORTS, a.run_id, a.pass_id, a.local_date)
    length = plan["settings"]["demand_window_minutes"]
    slide = plan["settings"]["demand_slide_minutes"]
    target = folder / plan["pass_id"] / ("reconcile-" + a.local_date.isoformat())
    with stage_attempt(REPORTS, a.run_id, "reconcile") as attempt:
        spark = session("daily-station-agreement")
        try:
            # Resolve each midnight independently using the Spark JVM's IANA timezone data.
            java = spark._jvm.java.time
            local = java.LocalDate.parse(str(a.local_date))
            zone = java.ZoneId.of(replay["timezone"])
            bounds = tuple(
                datetime.fromtimestamp(
                    d.atStartOfDay(zone).toEpochSecond(), timezone.utc
                )
                for d in (local, local.plusDays(1))
            )
            start, end, step = grid(a.local_date, length, slide, bounds)
            counts = station_counts(
                export_rows(folder, plan, "station_demand"),
                a.local_date,
                length,
                slide,
                bounds,
                (replay["selected_trips"], plan["counts"]["bike_errors"]),
            )
            clean = spark.read.parquet(batch["outputs"]["clean"]).where(
                (F.col("trip_date") == a.local_date)
                & (F.col("started_at_utc") >= F.lit(start))
                & (F.col("started_at_utc") < F.lit(end))
            )
            departures = clean.groupBy(
                F.col("start_station_id").alias("station_id")
            ).agg(F.count("*").alias("batch_departures"))
            stream = spark.createDataFrame(
                list(counts.items()), "station_id string, stream_departures long"
            )
            comparison = (
                departures.join(stream, "station_id", "full")
                .fillna(0)
                .withColumn(
                    "difference", F.col("stream_departures") - F.col("batch_departures")
                )
                .withColumn("exact_match", F.col("difference") == 0)
            )
            rows = [r.asDict() for r in comparison.orderBy("station_id").collect()]
            require_population(len(rows))
            evidence = late_evidence(clean, export_rows(folder, plan, "bike_errors"))
            discrepancies = []
            for r in rows:
                if r["difference"]:
                    audits = evidence[r["station_id"]]
                    discrepancies.append(
                        dict(
                            station_id=r["station_id"],
                            difference=r["difference"],
                            late_starts=audits,
                            unexplained_difference=r["difference"] + len(audits),
                        )
                    )
            matched = sum(r["exact_match"] for r in rows)
            result = attempt / "result"
            result.mkdir()
            store_csv(result / "stations.csv", rows)
            store_csv(
                result / "busiest-ten.csv",
                sorted(rows, key=lambda r: (-r["batch_departures"], r["station_id"]))[
                    :10
                ],
            )
            summary = dict(
                run_id=a.run_id,
                pass_id=plan["pass_id"],
                batch_run_id=batch["run_id"],
                dataset=replay["dataset"],
                local_date=str(a.local_date),
                timezone=replay["timezone"],
                start_utc=start.isoformat(),
                end_utc=end.isoformat(),
                window_minutes=length,
                slide_minutes=slide,
                intervals=(end - start) // step,
                units="departures",
                compared=len(rows),
                matched=matched,
                exact_percentage=100 * matched / len(rows),
                batch_departures=sum(r["batch_departures"] for r in rows),
                stream_departures=sum(counts.values()),
                spark_application_id=spark.sparkContext.applicationId,
                flink_job_id=plan["job_id"],
                checksums=batch["checksums"],
                completed_at=datetime.now(timezone.utc).isoformat(),
                revision=REVISION,
                clean_path=batch["outputs"]["clean"],
                input_start=plan["start"],
                input_stop=plan["stop"],
            )
            for name, data in (("summary", summary), ("discrepancies", discrepancies)):
                (result / (name + ".json")).write_text(
                    json.dumps(data, indent=2) + "\n"
                )
            if target.exists():
                raise FileExistsError(
                    "reconciliation already published at " + str(target)
                )
            result.rename(target)
            print(target)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
