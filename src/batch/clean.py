from functools import reduce
from pyspark.sql import functions as F
from batch.ingest import COLUMNS

c = F.col
RULES = [
    "malformed",
    "station",
    "missing_coordinate",
    "coordinate_range",
    "short",
    "long",
    "fast",
]


def decisions(spark, parts):
    groups = {}
    for part in parts:
        groups.setdefault(tuple(part["header"]), []).append(part["path"])
    frames = []
    for header, paths in groups.items():
        schema = (
            ", ".join(f"{key} STRING" for key in header) + ", _corrupt_record STRING"
        )
        frame = (
            spark.read.schema(schema)
            .option("header", True)
            .option("multiLine", True)
            .option("escape", '"')
            .csv(paths)
        )
        frames.append(
            frame.select(
                *COLUMNS, "_corrupt_record", F.input_file_name().alias("source_part")
            )
        )
    df = reduce(lambda a, b: a.unionByName(b), frames)
    invalid = c("_corrupt_record").isNotNull() | (
        F.length(F.trim(F.coalesce(c("ride_id"), F.lit("")))) == 0
    )
    def local(timestamp):
        return F.from_utc_timestamp(timestamp, "America/New_York")

    for key in ("started_at", "ended_at"):
        wall = F.to_timestamp(key)
        utc = F.to_utc_timestamp(wall, "America/New_York")
        hour = F.expr("INTERVAL 1 HOUR")
        df = df.withColumn(key + "_utc", utc)
        reason = (
            F.when(wall.isNull(), "unparseable")
            .when(local(utc) != wall, "nonexistent")
            .when(
                (local(utc - hour) == wall) | (local(utc + hour) == wall), "ambiguous"
            )
        )
        df = df.withColumn(key + "_error", reason)
        invalid = invalid | c(key + "_error").isNotNull()
    coords = ["start_lat", "start_lng", "end_lat", "end_lng"]
    for key in coords:
        df = df.withColumn(key, c(key).cast("double"))
    missing = reduce(
        lambda a, b: a | b,
        [c(k).isNull() | F.isnan(k) | (F.abs(c(k)) == float("inf")) for k in coords],
    )
    outside = reduce(
        lambda a, b: a | b,
        [F.abs(c(k)) > (90 if k.endswith("lat") else 180) for k in coords],
    )
    a, b = F.radians("start_lat"), F.radians("end_lat")
    h = (
        F.sin((b - a) / 2) ** 2
        + F.cos(a) * F.cos(b) * F.sin(F.radians(c("end_lng") - c("start_lng")) / 2) ** 2
    )
    df = (
        df.withColumn(
            "duration_min",
            (F.unix_micros("ended_at_utc") - F.unix_micros("started_at_utc"))
            / 60000000,
        )
        .withColumn(
            "distance_km",
            F.when(
                ~missing & ~outside,
                12742 * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), h)))),
            ),
        )
        .withColumn(
            "speed_kmh",
            F.when(c("duration_min") > 0, c("distance_km") * 60 / c("duration_min")),
        )
        .withColumn("trip_date", F.to_date("started_at"))
        .withColumn("arrival_date", F.to_date("ended_at"))
        .withColumn("hour_of_day", F.hour("started_at"))
        .withColumn("day_of_week", F.weekday("trip_date") + 1)
        .withColumn("is_weekend", c("day_of_week") >= 6)
    )
    station = reduce(
        lambda a, b: a | b,
        [
            F.length(F.trim(F.coalesce(c(k), F.lit("")))) == 0
            for k in ("start_station_id", "end_station_id")
        ],
    )
    flags = [
        invalid,
        station,
        missing,
        ~missing & outside,
        c("duration_min") < 1,
        c("duration_min") > 1440,
        c("speed_kmh") > 40,
    ]
    first = F.lit(None).cast("string")
    for name, flag in reversed(list(zip(RULES, flags))):
        df = df.withColumn(name, F.coalesce(flag, F.lit(False)))
        first = F.when(c(name), name).otherwise(first)
    return df.withColumn("reason", first)
