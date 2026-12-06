from pyspark.sql import functions as F, Window


def tables(trips):
    counts = trips.groupBy("start_station_id", "end_station_id").count()
    overall = Window.orderBy(F.desc("count"), "start_station_id", "end_station_id")
    origins = (
        counts.groupBy("start_station_id")
        .agg(F.sum("count").alias("departures"))
        .withColumn(
            "origin_rank",
            F.row_number().over(
                Window.orderBy(F.desc("departures"), "start_station_id")
            ),
        )
        .where("origin_rank <= 50")
    )
    within = Window.partitionBy("start_station_id").orderBy(
        F.desc("count"), "end_station_id"
    )
    return {
        "routes": counts.withColumn("rank", F.row_number().over(overall)).where(
            "rank <= 20"
        ),
        "destinations": counts.join(origins, "start_station_id")
        .withColumn("rank", F.row_number().over(within))
        .where("rank <= 3"),
    }
