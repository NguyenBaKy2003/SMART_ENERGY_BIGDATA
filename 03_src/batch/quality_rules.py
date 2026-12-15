from pyspark.sql import functions as F
from pyspark.sql.window import Window
def validate_readings(df):

    reason = (

        F.when(
            F.col("event_id").isNull()
            | (F.col("event_id") <= 0),
            "INVALID_EVENT_ID"
        )

        .when(
            F.col("meter_id").isNull()
            | (F.trim(F.col("meter_id")) == ""),
            "INVALID_METER_ID"
        )

        .when(
            F.col("event_time").isNull(),
            "INVALID_EVENT_TIME"
        )

        .when(
            F.col("ingest_time").isNull(),
            "INVALID_INGEST_TIME"
        )

        .when(
            F.col("ingest_time") < F.col("event_time"),
            "INVALID_TIME_ORDER"
        )

        .when(
            F.col("kwh_total").isNull()
            | F.isnan("kwh_total")
            | (F.abs(F.col("kwh_total")) == float("inf"))
            | (F.col("kwh_total") < 0),
            "INVALID_KWH"
        )

        .otherwise(
            F.lit(None).cast("string")
        )
    )

    return df.withColumn(
        "reject_reason",
        reason
    )
def validate_meter(df, meters):

    reference = meters.select(
        "meter_id"
    ).withColumn(
        "meter_exists",
        F.lit(True)
    )

    joined = df.join(

        F.broadcast(reference),

        on="meter_id",

        how="left"

    )

    return joined.withColumn(

        "reject_reason",

        F.when(

            F.col("reject_reason").isNull()
            & F.col("meter_exists").isNull(),

            F.lit("UNKNOWN_METER")

        ).otherwise(

            F.col("reject_reason")

        )

    ).drop("meter_exists")
def deduplicate(df, keys, reason):

    window = (

        Window.partitionBy(*keys)

        .orderBy(
            F.col("ingest_time").asc(),
            F.col("event_time").asc(),
            F.col("event_id").asc(),
            F.col("meter_id").asc(),
            F.col("kwh_total").asc()
        )

    )

    ranked = df.withColumn(

        "_row_number",

        F.row_number().over(window)

    )

    clean = ranked.filter(

        F.col("_row_number") == 1

    ).drop("_row_number")

    rejected = ranked.filter(

        F.col("_row_number") > 1

    ).drop(

        "_row_number"

    ).withColumn(

        "reject_reason",

        F.lit(reason)

    )

    return clean, rejected
def classify_readings(
    df,
    interval_minutes,
    gap_multiplier=1.5,
    late_threshold_seconds=60
):

    window = (

        Window.partitionBy("meter_id")

        .orderBy(
            "event_time",
            "event_id"
        )

    )

    df = (

        df.withColumn(

            "previous_time",

            F.lag("event_time").over(window)

        )

        .withColumn(

            "previous_kwh",

            F.lag("kwh_total").over(window)

        )

        .withColumn(

            "elapsed_minutes",

            (
                F.col("event_time").cast("double")
                - F.col("previous_time").cast("double")
            ) / 60.0

        )

        .withColumn(

            "raw_delta_kwh",

            F.col("kwh_total")
            - F.col("previous_kwh")

        )

    )

    df = (

        df.withColumn(

            "is_first",

            F.col("previous_time").isNull()

        )

        .withColumn(

            "is_gap",

            F.coalesce(

                F.col("elapsed_minutes")
                > interval_minutes * gap_multiplier,

                F.lit(False)

            )

        )

        .withColumn(

            "is_reset",

            F.coalesce(

                F.col("raw_delta_kwh") < 0,

                F.lit(False)

            )

        )

        .withColumn(

            "is_late",

            (
                F.col("ingest_time").cast("double")
                - F.col("event_time").cast("double")
            ) > late_threshold_seconds

        )

    )

    df = df.withColumn(

        "quality_status",

        F.when(
            F.col("is_first"),
            "FIRST"
        )

        .when(
            F.col("is_reset"),
            "RESET"
        )

        .when(
            F.col("is_gap"),
            "GAP"
        )

        .when(

            F.abs(

                F.col("elapsed_minutes")
                - interval_minutes

            ) > 0.000001,

            "IRREGULAR"

        )

        .otherwise("VALID")

    )

    df = df.withColumn(

        "missing_intervals_before",

        F.when(

            F.col("is_gap"),

            F.greatest(

                F.round(

                    F.col("elapsed_minutes")
                    / interval_minutes

                ).cast("long") - 1,

                F.lit(0)

            )

        ).otherwise(F.lit(0))

    )

    return df