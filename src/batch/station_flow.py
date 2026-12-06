from pyspark.sql import functions as F, Window


def tables(trips):
    def counts(station, day, name):
        return trips.groupBy(
            F.col(station).alias("station"), F.col(day).alias("day")
        ).agg(F.count("*").alias(name))

    flow = counts("start_station_id", "trip_date", "departures").join(
        counts("end_station_id", "arrival_date", "arrivals"), ["station", "day"], "full"
    )
    days = trips.sparkSession.sql(
        "select explode(sequence(date'2025-01-01',date'2025-07-31',interval 1 day)) as day"
    )
    daily = (
        flow.select("station")
        .distinct()
        .crossJoin(days)
        .join(flow, ["station", "day"], "left")
        .fillna(0)
        .withColumn("net", F.col("arrivals") - F.col("departures"))
    )
    mean = daily.groupBy("station").agg(F.avg("net").alias("average_daily_net"))
    result = {"daily": daily}
    for name, order in (("drains", F.asc), ("fills", F.desc)):
        rank = Window.orderBy(order("average_daily_net"), "station")
        result[name] = mean.withColumn("rank", F.row_number().over(rank)).where(
            "rank <= 10"
        )
    return result
