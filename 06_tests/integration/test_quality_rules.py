import sys
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark

from batch.quality_rules import (
    validate_readings,
    deduplicate,
    classify_readings
)


spark = create_spark(
    "M05_QUALITY_UNIT_TEST",
    master="local[2]"
)

try:

    rows = [

        (1, "M001", "08:00:00", "08:00:02", 100.0),

        (2, "M001", "08:30:00", "08:30:02", 102.0),

        (2, "M001", "08:30:00", "08:30:02", 102.0),

        (3, "M001", "09:00:00", "09:00:02", 105.0),

        (4, "M001", "10:00:00", "10:00:02", 111.0),

        (5, "M001", "10:30:00", "11:15:00", 113.0),

        (6, "M001", "11:00:00", "11:00:02", 0.0),

        (7, "M001", "11:30:00", "11:30:02", 2.0),

        (8, "M001", "12:00:00", "12:00:02", -1.0)

    ]

    df = spark.createDataFrame(

        rows,

        [

            "event_id",

            "meter_id",

            "event_time",

            "ingest_time",

            "kwh_total"

        ]

    )

    for column in ["event_time", "ingest_time"]:

        df = df.withColumn(

            column,

            F.to_timestamp(

                F.concat(

                    F.lit("2026-10-01 "),

                    F.col(column)

                )

            )

        )

    validated = validate_readings(df)

    invalid = validated.filter(

        F.col("reject_reason").isNotNull()

    )

    assert invalid.count() == 1

    print("[PASS] Invalid kWh detection")

    valid = validated.filter(

        F.col("reject_reason").isNull()

    )

    clean, duplicates = deduplicate(

        valid,

        ["event_id"],

        "DUPLICATE_EVENT_ID"

    )

    assert duplicates.count() == 1

    assert clean.count() == 7

    print("[PASS] Duplicate detection")

    classified = classify_readings(
        clean,
        interval_minutes=30
    )

    classified.select(

        "event_id",

        "kwh_total",

        "previous_kwh",

        "elapsed_minutes",

        "raw_delta_kwh",

        "quality_status",

        "is_late"

    ).orderBy("event_id").show(
        truncate=False
    )

    result = {

        r["event_id"]: r.asDict()

        for r in classified.collect()

    }

    assert result[1]["quality_status"] == "FIRST"

    assert result[2]["quality_status"] == "VALID"

    assert result[4]["quality_status"] == "GAP"

    assert result[4]["missing_intervals_before"] == 1

    assert result[5]["is_late"] is True

    assert result[6]["quality_status"] == "RESET"

    assert result[7]["quality_status"] == "VALID"

    print("[PASS] First reading")
    print("[PASS] Valid interval")
    print("[PASS] Gap detection")
    print("[PASS] Missing interval")
    print("[PASS] Late arrival")
    print("[PASS] Reset detection")
    print("[PASS] Recovery after reset")

    print("\nM05_QUALITY_RULES_PASS")

finally:

    spark.stop()