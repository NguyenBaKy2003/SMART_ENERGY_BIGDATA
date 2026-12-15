from pyspark.sql import functions as F
from pyspark.sql.window import Window


def detect_anomalies(

    df,

    baseline_days=7,

    zscore_threshold=3.0,

    minimum_samples=3

):

    result = (

        df.withColumn(

            "local_event_time",

            F.from_utc_timestamp(

                "event_time",

                "Asia/Ho_Chi_Minh"

            )

        )

        .withColumn(

            "time_slot",

            F.hour("local_event_time") * 60

            + F.minute("local_event_time")

        )

        .withColumn(

            "event_epoch",

            F.col("event_time").cast("long")

        )

    )

    window = (

        Window.partitionBy(

            "meter_id",

            "time_slot"

        )

        .orderBy("event_epoch")

        .rangeBetween(

            -baseline_days * 86400,

            -1

        )

    )
    result = result.withColumn(

        "baseline_power",

        F.when(

            (F.col("quality_status") == "VALID")

            & ~F.col("capacity_alert"),

            F.col("average_kw")

        )

    )

    result = (

        result.withColumn(

            "baseline_count",

            F.count("baseline_power").over(window)

        )

        .withColumn(

            "baseline_mean_kw",

            F.avg("baseline_power").over(window)

        )

        .withColumn(

            "baseline_std_kw",

            F.stddev_samp(
                "baseline_power"
            ).over(window)

        )

    )

    result = result.withColumn(

        "baseline_ready",

        F.col("baseline_count") >= minimum_samples

    )

    result = result.withColumn(

        "zscore",

        F.when(

            F.col("baseline_ready")

            & (F.col("baseline_std_kw") > 0),

            (

                F.col("average_kw")

                - F.col("baseline_mean_kw")

            ) / F.col("baseline_std_kw")

        )

    )

    result = result.withColumn(

        "statistical_threshold_kw",

        F.when(

            F.col("baseline_ready"),

            F.greatest(

                F.col("baseline_mean_kw")

                + zscore_threshold
                * F.coalesce(
                    F.col("baseline_std_kw"),
                    F.lit(0.0)
                ),

                F.col("baseline_mean_kw") * 1.05

            )

        )

    )
    result = result.withColumn(

        "statistical_alert",

        F.coalesce(

            (F.col("quality_status") == "VALID")

            & F.col("baseline_ready")

            & (

                F.col("average_kw")

                > F.col("statistical_threshold_kw")

            ),

            F.lit(False)

        )

    )

    result = result.withColumn(

        "is_power_anomaly",

        F.col("capacity_alert")

        | F.col("statistical_alert")

    )

    result = result.withColumn(

        "anomaly_type",

        F.when(

            F.col("is_reset"),

            "RESET"

        )

        .when(

            F.col("capacity_alert")

            & F.col("statistical_alert"),

            "CAPACITY_AND_STATISTICAL"

        )

        .when(

            F.col("capacity_alert"),

            "CAPACITY_SPIKE"

        )

        .when(

            F.col("statistical_alert"),

            "STATISTICAL_SPIKE"

        )

        .when(

            F.col("is_gap"),

            "GAP"

        )

        .otherwise("NORMAL")

    )

    return result.drop(

        "baseline_power",

        "event_epoch"

    )
