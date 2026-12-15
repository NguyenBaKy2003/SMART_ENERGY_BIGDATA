import sys
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from batch.anomaly_rules import detect_anomalies


spark = create_spark(
    "M09_ANOMALY_TEST",
    master="local[2]"
)

try:

    rows = [

        (1, "M001", "2026-10-01 12:00:00",
         5.0, False),

        (2, "M001", "2026-10-02 12:00:00",
         5.0, False),

        (3, "M001", "2026-10-03 12:00:00",
         5.0, False),

        (4, "M001", "2026-10-04 12:00:00",
         5.0, False),

        (5, "M001", "2026-10-05 12:00:00",
         5.0, False),

        (6, "M001", "2026-10-06 12:00:00",
         5.0, False),

        (7, "M001", "2026-10-07 12:00:00",
         5.0, False),

        (8, "M001", "2026-10-08 12:00:00",
         9.0, False),

        (9, "M001", "2026-10-09 12:00:00",
         15.0, True)

    ]

    df = spark.createDataFrame(

        rows,

        [

            "event_id",

            "meter_id",

            "event_time",

            "average_kw",

            "capacity_alert"

        ]

    )

    df = (

        df.withColumn(

            "event_time",

            F.to_timestamp("event_time")

        )

        .withColumn(

            "quality_status",

            F.lit("VALID")

        )

        .withColumn("is_reset", F.lit(False))

        .withColumn("is_gap", F.lit(False))

    )

    result = detect_anomalies(df)

    result.select(

        "event_id",

        "average_kw",

        "baseline_count",

        "baseline_mean_kw",

        "baseline_std_kw",

        "statistical_alert",

        "anomaly_type"

    ).orderBy("event_id").show(truncate=False)

    actual = {

        row["event_id"]: row.asDict()

        for row in result.collect()

    }

    assert actual[1]["baseline_count"] == 0

    assert actual[1]["baseline_ready"] is False

    assert actual[8]["baseline_count"] == 7

    assert actual[8]["baseline_mean_kw"] == 5.0

    assert actual[8]["statistical_alert"] is True

    assert actual[8]["anomaly_type"] == (
        "STATISTICAL_SPIKE"
    )

    assert actual[9]["is_power_anomaly"] is True

    print("[PASS] Historical baseline")
    print("[PASS] Minimum history")
    print("[PASS] No current reading leakage")
    print("[PASS] Statistical spike")
    print("[PASS] Capacity spike")

    print("M09_ANOMALY_RULES_PASS")

finally:

    spark.stop()