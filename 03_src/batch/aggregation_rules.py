from pyspark.sql import functions as F
from pyspark.sql.window import Window


def aggregate_consumption(df, group_columns):

    return df.groupBy(*group_columns).agg(

        F.count("*").alias("observed_readings"),

        F.countDistinct("meter_id").alias(
            "observed_meters"
        ),

        F.count("consumption_kwh").alias(
            "valid_intervals"
        ),

        F.sum("consumption_kwh").alias(
            "total_consumption_kwh"
        ),

        F.sum("gap_kwh").alias(
            "unallocated_gap_kwh"
        ),

        F.max("average_kw").alias(
            "max_meter_kw"
        ),

        F.sum(
            F.col("is_reset").cast("long")
        ).alias("reset_events"),

        F.sum(
            F.col("is_gap").cast("long")
        ).alias("gap_events"),

        F.sum(
            F.col("is_late").cast("long")
        ).alias("late_events"),

        F.sum(
            F.col("capacity_alert").cast("long")
        ).alias("capacity_alerts")

    )
def build_meter_daily(
    df,
    meters,
    spark,
    start_date,
    days,
    interval_minutes
):

    expected_per_day = 1440 // interval_minutes

    calendar = spark.range(days).select(

        F.date_add(

            F.lit(start_date).cast("date"),

            F.col("id").cast("int")

        ).alias("event_date")

    )

    # All expected meter-date combinations.

    expected = meters.select(

        "meter_id",
        "zone_id",
        "customer_type"

    ).crossJoin(calendar)

    actual = df.groupBy(

        "meter_id",
        "event_date"

    ).agg(

        F.count("*").alias("observed_readings"),

        F.count(
            "consumption_kwh"
        ).alias("valid_intervals"),

        F.sum(
            "consumption_kwh"
        ).alias("total_consumption_kwh"),

        F.sum(
            "missing_intervals_before"
        ).alias("internal_missing")

    )

    daily = expected.join(

        actual,

        on=["meter_id", "event_date"],

        how="left"

    )

    daily = daily.fillna({

        "observed_readings": 0,

        "valid_intervals": 0,

        "internal_missing": 0

    })

    daily = (

        daily.withColumn(

            "expected_readings",

            F.lit(expected_per_day)

        )

        .withColumn(

            "missing_readings",

            F.col("expected_readings")
            - F.col("observed_readings")

        )

        .withColumn(

            "missing_rate",

            F.col("missing_readings")
            / F.col("expected_readings")

        )

        .withColumn(

            "reading_coverage",

            F.col("observed_readings")
            / F.col("expected_readings")

        )

        .withColumn(

            "valid_slot_coverage",

            F.col("valid_intervals")
            / F.col("expected_readings")

        )

    )

    return daily

def build_zone_interval(df, meters):

    zone_capacity = meters.groupBy(

        "zone_id"

    ).agg(

        F.count("*").alias("expected_meters"),

        F.sum("capacity_kw").alias(
            "zone_capacity_kw"
        )

    )

    interval = df.groupBy(

        "zone_id",
        "event_date",
        "event_time"

    ).agg(

        F.sum("average_kw").alias(
            "observed_zone_kw"
        ),

        F.count("average_kw").alias(
            "valid_meters"
        ),

        F.count("*").alias(
            "observed_meters"
        ),

        F.sum("consumption_kwh").alias(
            "interval_consumption_kwh"
        )

    )

    result = interval.join(

        F.broadcast(zone_capacity),

        on="zone_id",

        how="left"

    )

    result = result.withColumn(

        "meter_coverage",

        F.col("valid_meters")
        / F.col("expected_meters")

    )

    result = result.withColumn(

        "local_event_time",

        F.from_utc_timestamp(

            "event_time",

            "Asia/Ho_Chi_Minh"

        )

    )

    return result


def build_zone_peak(
    zone_interval,
    minimum_coverage=0.95
):

    window = Window.partitionBy(

        "zone_id",
        "event_date"

    ).orderBy(

        F.col("observed_zone_kw").desc_nulls_last(),

        F.col("event_time").asc()

    )

    eligible = zone_interval.filter(

        (F.col("meter_coverage") >= minimum_coverage)

        & F.col("observed_zone_kw").isNotNull()

    )

    peak = eligible.withColumn(

        "_rank",

        F.row_number().over(window)

    ).filter(

        F.col("_rank") == 1

    ).drop("_rank")

    return peak.select(

        "zone_id",

        "event_date",

        F.col("event_time").alias("peak_time_utc"),

        F.col("local_event_time").alias(
            "peak_time_local"
        ),

        F.col("observed_zone_kw").alias(
            "peak_demand_kw"
        ),

        "valid_meters",

        "expected_meters",

        "meter_coverage",

        "zone_capacity_kw"

    )
