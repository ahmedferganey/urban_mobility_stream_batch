import csv
from datetime import datetime, timezone
import json

from pyspark.sql import functions as F

from batch import demand, routes, station_flow
from batch.bike_types import comparison
from batch.clean import RULES, decisions
from batch.storage import REPORTS, REVISION, Storage, arguments, session
from common.runs import publish, stage_attempt


def export(df, destination, keys, limit):
    ordered = df.orderBy(*keys).limit(limit)
    with destination.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        for row in ordered.toLocalIterator():
            writer.writerow([json.dumps(v) if isinstance(v, list) else v for v in row])


def run():
    args = arguments()
    with stage_attempt(REPORTS, args.run_id, "batch") as attempt:
        folder = REPORTS / args.run_id
        load = json.loads((folder / "ingest.json").read_text())
        if (folder / "batch.json").exists():
            if json.loads((folder / "batch.json").read_text())["revision"] != REVISION:
                raise ValueError("conflicting completed batch")
            return
        spark = session("historical-bike-analytics")
        spark.sparkContext.setLogLevel("WARN")
        store = Storage(spark, args.run_id, "batch")
        df = decisions(spark, load["parts"]).persist()
        expressions = [
            F.count("*").alias("raw"),
            F.count(F.when(F.col("reason").isNull(), 1)).alias("kept"),
        ]
        for name in RULES:
            expressions.extend(
                [
                    F.count(F.when(F.col(name), 1)).alias("independent_" + name),
                    F.count(F.when(F.col("reason") == name, 1)).alias(
                        "exclusive_" + name
                    ),
                ]
            )
        totals = df.agg(*expressions).first().asDict()
        if totals["raw"] != load["rows"] or totals["raw"] != totals["kept"] + sum(
            totals["exclusive_" + name] for name in RULES
        ):
            raise ValueError("raw row accounting mismatch")
        clean_path = store.temp + "/clean"
        retained = df.where("reason is null").drop(
            "reason", "_corrupt_record", *RULES
        )
        retained.write.partitionBy("trip_date").parquet(clean_path)
        clean = spark.read.schema(retained.schema).parquet(clean_path)
        if clean.count() != totals["kept"]:
            raise ValueError("clean readback count mismatch")
        totals["distinct_start_stations"] = clean.select("start_station_id").distinct().count()
        quality = [
            (kind, name, totals[kind + "_" + name])
            for kind in ("exclusive", "independent")
            for name in RULES
        ]
        quality += [("total", key, totals[key]) for key in ("raw", "kept")]
        for key in ("started_at_error", "ended_at_error"):
            quality.extend(
                (key, row[key], row["count"])
                for row in df.where(F.col(key).isNotNull())
                .groupBy(key)
                .count()
                .collect()
            )
        quality += [
            (
                "diagnostic",
                "duplicate_ride_ids",
                clean.groupBy("ride_id").count().where("count > 1").count(),
            ),
            (
                "diagnostic",
                "arrival_spillovers",
                clean.where(
                    "arrival_date not between date'2025-01-01' and date'2025-07-31'"
                ).count(),
            ),
        ]
        df.unpersist()
        tables = {
            "quality": spark.createDataFrame(
                quality, "kind string, rule string, count long"
            ),
            **station_flow.tables(clean),
            **demand.tables(clean),
            **routes.tables(clean),
            "bikes": comparison(clean),
        }
        keys = {
            "quality": ["kind", "rule"],
            "daily": ["station", "day"],
            "fills": ["rank"],
            "drains": ["rank"],
            "demand": ["is_weekend", "hour_of_day"],
            "peaks": ["is_weekend", "segment"],
            "routes": ["rank"],
            "destinations": ["origin_rank", "rank"],
            "bikes": ["rideable_type", "member_casual"],
        }
        for name, table in tables.items():
            path = store.temp + "/" + name
            table.write.parquet(path)
            export(
                spark.read.parquet(path), attempt / (name + ".csv"), keys[name], 1000
            )
        if load["dataset"] == "fixture":
            export(clean, attempt / "clean.csv", ["ride_id"], 1000)
        store.commit()
        for output in attempt.glob("*.csv"):
            output.replace(folder / output.name)
        publish(
            REPORTS,
            args.run_id,
            "batch",
            dict(
                dataset=load["dataset"],
                completed_at=datetime.now(timezone.utc).isoformat(),
                revision=REVISION,
                settings={
                    "timezone": "America/New_York",
                    "quantile_accuracy": 10000,
                    "csv_limit": 1000,
                },
                checksums=load["checksums"],
                source="ingest.json",
                spark_master=spark.sparkContext.master,
                application_id=spark.sparkContext.applicationId,
                outputs={k: store.final + "/" + k for k in ["clean", *tables]},
                **totals,
            ),
        )
        spark.stop()


if __name__ == "__main__":
    run()
