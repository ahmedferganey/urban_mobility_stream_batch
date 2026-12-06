from pyspark.sql import functions as F


def comparison(trips):
    return trips.groupBy("rideable_type", "member_casual").agg(
        F.count("*").alias("trips"),
        F.avg("duration_min").alias("mean_minutes"),
        F.percentile_approx("duration_min", 0.5, 10000).alias("median_minutes"),
        F.avg("distance_km").alias("mean_km"),
        F.percentile_approx("duration_min", 0.9, 10000).alias("p90_minutes"),
    )
