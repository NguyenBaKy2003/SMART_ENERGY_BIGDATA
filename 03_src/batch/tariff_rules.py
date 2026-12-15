from pyspark.sql import functions as F


def get_time_band(timestamp_column):

    hour = F.hour(timestamp_column)

    return (

        F.when(
            (hour >= 22) | (hour < 6),
            "OFF_PEAK"
        )

        .when(
            ((hour >= 9) & (hour < 11))
            | ((hour >= 17) & (hour < 20)),
            "PEAK"
        )

        .otherwise("NORMAL")

    )

def classify_tariff_intervals(df):

    result = (

        df.withColumn(

            "local_interval_start",

            F.from_utc_timestamp(
                "previous_time",
                "Asia/Ho_Chi_Minh"
            )

        )

        .withColumn(

            "local_interval_end",

            F.from_utc_timestamp(
                "event_time",
                "Asia/Ho_Chi_Minh"
            )

        )

        .withColumn(

            "start_band",

            get_time_band(
                F.col("local_interval_start")
            )

        )

        .withColumn(

            "end_band",

            get_time_band(

                F.col("local_interval_end")
                - F.expr("INTERVAL 1 MICROSECOND")

            )

        )

        .withColumn(

            "tariff_date",

            F.to_date("local_interval_start")

        )

    )

    result = result.withColumn(

        "time_band",

        F.when(

            F.col("quality_status") != "VALID",

            F.lit(None).cast("string")

        )

        .when(

            F.col("start_band") != F.col("end_band"),

            "CROSS_BAND"

        )

        .otherwise(F.col("start_band"))

    )

    return result


def calculate_cost(df, tariffs):

    classified = classify_tariff_intervals(df)

    joined = classified.join(

        F.broadcast(tariffs),

        on=[
            "customer_type",
            "time_band"
        ],

        how="left"

    )

    result = joined.withColumn(

        "cost_status",

        F.when(

            F.col("quality_status") != "VALID",

            "EXCLUDED_QUALITY"

        )

        .when(

            F.col("time_band") == "CROSS_BAND",

            "CROSS_BAND"

        )

        .when(

            F.col("price_vnd_kwh").isNull(),

            "MISSING_TARIFF"

        )

        .otherwise("COSTED")

    )

    result = result.withColumn(

        "estimated_cost_vnd",

        F.when(

            F.col("cost_status") == "COSTED",

            F.col("consumption_kwh")
            * F.col("price_vnd_kwh")

        ).otherwise(

            F.lit(None).cast("double")

        )

    )

    return result