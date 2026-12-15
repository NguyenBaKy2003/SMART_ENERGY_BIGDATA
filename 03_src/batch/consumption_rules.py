from pyspark.sql import functions as F


def calculate_consumption(
    df,
    capacity_multiplier=1.2
):

    df = df.withColumn(

        "consumption_kwh",

        F.when(

            F.col("quality_status") == "VALID",

            F.col("raw_delta_kwh")

        ).otherwise(

            F.lit(None).cast("double")

        )

    )

    df = df.withColumn(

        "average_kw",

        F.when(

            (F.col("quality_status") == "VALID")
            & (F.col("elapsed_minutes") > 0),

            F.col("consumption_kwh")
            / (
                F.col("elapsed_minutes") / 60.0
            )

        ).otherwise(

            F.lit(None).cast("double")

        )

    )

    df = df.withColumn(

        "gap_kwh",

        F.when(

            F.col("is_gap")

            & ~F.col("is_reset")

            & (F.col("raw_delta_kwh") >= 0),

            F.col("raw_delta_kwh")

        ).otherwise(

            F.lit(None).cast("double")

        )

    )

    df = df.withColumn(

        "capacity_alert",

        F.coalesce(

            F.col("average_kw")
            > F.col("capacity_kw") * capacity_multiplier,

            F.lit(False)

        )

    )

    return df