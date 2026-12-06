from pyspark.sql import functions as F


def tables(trips):
    pivot = (
        trips.groupBy("is_weekend", "hour_of_day")
        .pivot("member_casual", ["member", "casual"])
        .count()
    )
    grid = trips.sparkSession.createDataFrame(
        [(w, h) for w in (False, True) for h in range(24)],
        ["is_weekend", "hour_of_day"],
    )
    hourly = grid.join(pivot, ["is_weekend", "hour_of_day"], "left").fillna(0)
    segments = hourly.selectExpr(
        "is_weekend",
        "hour_of_day",
        "stack(2,'member',member,'casual',casual) as (segment,trips)",
    )
    keys = ["is_weekend", "segment"]
    peaks = (
        segments.join(
            segments.groupBy(*keys).agg(F.max("trips").alias("trips")), keys + ["trips"]
        )
        .groupBy(*keys, "trips")
        .agg(
            F.min("hour_of_day").alias("peak_hour"),
            F.sort_array(F.collect_list("hour_of_day")).alias("tied_hours"),
        )
    )
    return {"demand": hourly, "peaks": peaks}
