"""Materialize the small hand-authored cleaned input for the replay integration test."""

import hashlib
import sys
from pathlib import Path
from pyspark.sql import functions as F
from batch.storage import session, REPORTS, Storage, REVISION
from common.runs import publish

run = sys.argv[1]
spark = session("stream-test-cohort")
path = (
    Path(sys.argv[2])
    if len(sys.argv) > 2
    else Path("/workspace/tests/fixtures/stream/cohort.csv")
)
rows = spark.read.option("header", True).csv("file://" + str(path))
for field, kind in [
    ("trip_date", "date"),
    ("started_at_utc", "timestamp"),
    ("ended_at_utc", "timestamp"),
]:
    rows = rows.withColumn(field, F.col(field).cast(kind))
store = Storage(spark, run, "cleaned-fixture")
rows.withColumn("member_casual", F.lit("member")).withColumn(
    "rideable_type", F.lit("classic_bike")
).write.parquet(store.temp)
store.commit()
publish(
    REPORTS,
    run,
    "batch",
    dict(
        revision=REVISION,
        dataset="fixture",
        settings={},
        checksums={path.name: hashlib.sha256(path.read_bytes()).hexdigest()},
        outputs={"clean": store.final},
    ),
)
spark.stop()
