import argparse
import os
from pathlib import Path
from uuid import uuid4


def arguments(ingest=False):
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    if ingest:
        parser.add_argument(
            "--dataset", choices=("fixture", "assignment"), required=True
        )
    return parser.parse_args()


def session(name):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


class Storage:
    def __init__(self, spark, run_id, stage):
        self.jvm = spark._jvm
        self.path = self.jvm.org.apache.hadoop.fs.Path
        self.final = f"hdfs://namenode:9000/bike/runs/{run_id}/{stage}"
        self.temp = self.final + ".attempt-" + uuid4().hex
        self.fs = self.path(self.final).getFileSystem(spark._jsc.hadoopConfiguration())

    def commit(self):
        if self.fs.exists(self.path(self.final)) or not self.fs.rename(
            self.path(self.temp), self.path(self.final)
        ):
            raise RuntimeError(f"cannot publish {self.final}")


REPORTS = Path("/evidence")
REVISION = os.environ.get("BATCH_REVISION")
