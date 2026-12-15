import argparse
import json
import sys
import time

from pathlib import Path

from pyspark.sql import functions as F
from pyspark import StorageLevel


sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1])
)

from common.config import (
    load_config,
    get_profile,
    get_data_path
)

from common.schemas import METER_SCHEMA
from common.spark_session import create_spark

from batch.quality_rules import (
    validate_readings,
    validate_meter,
    deduplicate,
    classify_readings
)


def run_quality(profile_name):

    started = time.perf_counter()

    config = load_config()
    profile = get_profile(profile_name)

    root = get_data_path(profile_name)

    interval = profile["interval_minutes"]

    rules = config["business_rules"]

    with open(
        root / "manifest.json",
        encoding="utf-8"
    ) as file:

        manifest = json.load(file)

    spark = create_spark(
        f"M05_QUALITY_{profile_name}"
    )

    try:

        # 1. Read Bronze and Meter.

        bronze = spark.read.parquet(

            (root / "bronze" / "reading").as_posix()

        )

        meters = (

            spark.read

            .option("header", True)

            .option("mode", "FAILFAST")

            .schema(METER_SCHEMA)

            .csv(

                (root / "reference" / "meter.csv")
                .as_posix()

            )

        )

        source_rows = bronze.count()

        assert source_rows == manifest["raw_rows"]

        assert meters.count() == profile["meters"]

        assert meters.select(
            "meter_id"
        ).distinct().count() == profile["meters"]

        print("Source rows:", source_rows)

        # 2. Validate readings.

        validated = validate_readings(bronze)

        validated = validate_meter(
            validated,
            meters
        ).persist(StorageLevel.MEMORY_AND_DISK)

        validated.count()

        invalid = validated.filter(

            F.col("reject_reason").isNotNull()

        )

        valid = validated.filter(

            F.col("reject_reason").isNull()

        )

        # 3. Deduplicate event ID.

        clean, duplicate_events = deduplicate(

            valid,

            ["event_id"],

            "DUPLICATE_EVENT_ID"

        )

        # 4. Deduplicate meter and event time.

        clean, duplicate_times = deduplicate(

            clean,

            ["meter_id", "event_time"],

            "DUPLICATE_METER_TIME"

        )

        # 5. Combine rejected records.

        quarantine = (

            invalid

            .unionByName(duplicate_events)

            .unionByName(duplicate_times)

        )

        quarantine_path = (
            root / "quarantine" / "reading"
        )

        quarantine.write.mode(
            "overwrite"
        ).parquet(
            quarantine_path.as_posix()
        )

        # 6. Join meter attributes.

        enriched = clean.drop(

            "reject_reason"

        ).join(

            F.broadcast(meters),

            on="meter_id",

            how="inner"

        )

        # 7. Classify time series.

        quality = classify_readings(

            enriched,

            interval_minutes=interval,

            gap_multiplier=rules["gap_multiplier"],

            late_threshold_seconds=rules[
                "late_threshold_seconds"
            ]

        )

        quality_path = (

            root / "silver" / "quality"

        )

        # 8. Write Silver Quality.

        (

            quality.repartition(
                16,
                "event_date"
            )

            .write

            .mode("overwrite")

            .partitionBy("event_date")

            .parquet(
                quality_path.as_posix()
            )

        )

        validated.unpersist()

        # 9. Read back saved datasets.

        saved = spark.read.parquet(
            quality_path.as_posix()
        )

        rejected = spark.read.parquet(
            quarantine_path.as_posix()
        )

        clean_rows = saved.count()

        rejected_rows = rejected.count()

        print("\n===== RECONCILIATION =====")

        assert source_rows == (
            clean_rows + rejected_rows
        )

        assert clean_rows == (
            manifest["expected_unique_readings"]
        )

        assert saved.select(
            "event_id"
        ).distinct().count() == clean_rows

        assert saved.select(
            "meter_id", "event_time"
        ).distinct().count() == clean_rows

        print("[PASS] Row reconciliation")

        print("[PASS] Unique event ID")

        print("[PASS] Unique meter timestamp")

        print("\n===== QUALITY SUMMARY =====")

        status_counts = {

            row["quality_status"]: row["count"]

            for row in saved.groupBy(
                "quality_status"
            ).count().collect()

        }

        for status, count in status_counts.items():

            print(status, count)

        reject_counts = {

            row["reject_reason"]: row["count"]

            for row in rejected.groupBy(
                "reject_reason"
            ).count().collect()

        }

        assert status_counts.get(
            "FIRST", 0
        ) == profile["meters"]

        assert reject_counts.get(
            "DUPLICATE_EVENT_ID", 0
        ) == manifest["anomalies"]["DUPLICATE"]

        assert rejected_rows == (
            manifest["anomalies"]["DUPLICATE"]
        )

        stats = saved.agg(

            F.sum(
                F.col("is_gap").cast("long")
            ).alias("gap_events"),

            F.sum(
                F.col("is_reset").cast("long")
            ).alias("reset_events"),

            F.sum(
                F.col("is_late").cast("long")
            ).alias("late_events"),

            F.sum(
                "missing_intervals_before"
            ).alias("internal_missing")

        ).first().asDict()

        assert stats["late_events"] == (
            manifest["anomalies"]["LATE"]
        )

        seconds = time.perf_counter() - started

        metadata = {

            "module": "M05",

            "profile": profile_name,

            "source_rows": source_rows,

            "clean_rows": clean_rows,

            "quarantine_rows": rejected_rows,

            "quality_status": status_counts,

            "reject_reasons": reject_counts,

            "quality_statistics": stats,

            "duration_seconds": round(seconds, 3),

            "rows_per_second": round(
                source_rows / seconds, 2
            ),

            "status": "PASS"

        }

        with open(

            root / "silver" / "quality_manifest.json",

            "w",

            encoding="utf-8"

        ) as file:

            json.dump(metadata, file, indent=4)

        print(json.dumps(metadata, indent=4))

        print(f"\nM05_{profile_name}_PASS")

    finally:

        spark.stop()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(

        "--profile",

        choices=["DEV", "TEST", "LARGE"],

        default="DEV"

    )

    args = parser.parse_args()

    run_quality(args.profile)