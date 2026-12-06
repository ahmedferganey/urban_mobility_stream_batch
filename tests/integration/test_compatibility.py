"""Run with spark-submit inside the Compose Spark master."""

from uuid import uuid4
from pyspark.sql import SparkSession

if __name__ == "__main__":
    spark = SparkSession.builder.appName("foundation-smoke").getOrCreate()
    assert spark.sparkContext.master.startswith("spark://")
    path = "hdfs://namenode:9000/fixture-foundation/" + uuid4().hex
    spark.range(8, numPartitions=2).write.parquet(path)
    assert sorted(r.id for r in spark.read.parquet(path).collect()) == list(range(8))
    spark.stop()
