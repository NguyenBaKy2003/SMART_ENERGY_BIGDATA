import argparse
import json
import sys
import time

from pathlib import Path

from pyspark.sql import functions as F


sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1])
)

from common.config import (
    load_config,
    get_data_path
)

from common.spark_session import create_spark

from batch.consumption_rules import calculate_consumption


def run_consumption(profile_name):

    started = time.perf_counter()

    root = get_data_path(profile_name)

    config = load_config()

    with open(

        root / "silver" / "quality_manifest.json",

        encoding="utf-8"

    ) as file:

        quality_manifest = json.load(file)

    assert quality_manifest["status"] == "PASS"

    spark = create_spark(

        f"M06_CONSUMPTION_{profile_name}"

    )

    try:

        source = spark.read.parquet(

            (root / "silver" / "quality").as_posix()

        )

        consumption = calculate_consumption(

            source,

            capacity_multiplier=config[
                "business_rules"
            ]["capacity_multiplier"]

        )

        output = (

            root / "silver" / "consumption"

        )

        (

            consumption

            .repartition(16, "event_date")

            .write

            .mode("overwrite")

            .partitionBy("event_date")

            .parquet(output.as_posix())

        )

        saved = spark.read.parquet(
            output.as_posix()
        )

        stats = saved.agg(

            F.count("*").alias("rows"),

            F.count(
                "consumption_kwh"
            ).alias("valid_intervals"),

            F.sum(
                "consumption_kwh"
            ).alias("total_consumption_kwh"),

            F.sum(
                "gap_kwh"
            ).alias("unallocated_gap_kwh"),

            F.max(
                "average_kw"
            ).alias("max_meter_kw"),

            F.avg(
                "average_kw"
            ).alias("mean_meter_kw"),

            F.sum(

                F.col("capacity_alert").cast("long")

            ).alias("capacity_alerts")

        ).first().asDict()

        # T01 - Row reconciliation.

        assert stats["rows"] == (
            quality_manifest["clean_rows"]
        )

        print("[PASS] Row reconciliation")

        # T02 - Non-negative consumption.

        assert saved.filter(

            F.col("consumption_kwh") < 0

        ).count() == 0

        print("[PASS] Non-negative consumption")

        # T03 - Exclude invalid intervals.

        assert saved.filter(

            (F.col("quality_status") != "VALID")

            & (

                F.col("consumption_kwh").isNotNull()

                | F.col("average_kw").isNotNull()

            )

        ).count() == 0

        print("[PASS] Exclude FIRST/RESET/GAP/IRREGULAR")

        # T04 - Valid interval completeness.

        assert saved.filter(

            (F.col("quality_status") == "VALID")

            & (

                F.col("consumption_kwh").isNull()

                | F.col("average_kw").isNull()

            )

        ).count() == 0

        print("[PASS] Valid interval completeness")

        # T05 - Power calculation.

        assert saved.filter(

            F.abs(

                F.col("average_kw")
                * F.col("elapsed_minutes")
                / 60.0

                - F.col("consumption_kwh")

            ) > 0.000001

        ).count() == 0

        print("[PASS] Average power formula")

        # T06 - Gap allocation protection.

        assert saved.filter(

            F.col("is_gap")

            & F.col("consumption_kwh").isNotNull()

        ).count() == 0

        print("[PASS] No gap allocation")

        # T07 - Reset protection.

        assert saved.filter(

            F.col("is_reset")

            & (

                F.col("gap_kwh").isNotNull()

                | F.col("consumption_kwh").isNotNull()

            )

        ).count() == 0

        print("[PASS] Reset protection")

        # T08 - Capacity alert.

        multiplier = config[
            "business_rules"
        ]["capacity_multiplier"]

        assert saved.filter(

            F.col("capacity_alert")

            != F.coalesce(

                F.col("average_kw")
                > F.col("capacity_kw") * multiplier,

                F.lit(False)

            )

        ).count() == 0

        print("[PASS] Capacity alert formula")

        seconds = time.perf_counter() - started

        metadata = {

            "module": "M06",

            "profile": profile_name,

            **stats,

            "duration_seconds": round(seconds, 3),

            "rows_per_second": round(
                stats["rows"] / seconds, 2
            ),

            "tests_passed": 8,

            "status": "PASS"

        }

        with open(

            root / "silver" / "consumption_manifest.json",

            "w",

            encoding="utf-8"

        ) as file:

            json.dump(metadata, file, indent=4)

        print("\n===== CONSUMPTION SUMMARY =====")

        print(json.dumps(metadata, indent=4))

        print(f"\nM06_{profile_name}_PASS")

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

    run_consumption(args.profile)