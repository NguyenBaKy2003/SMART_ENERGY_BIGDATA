from pathlib import Path
from datetime import datetime, timezone
from time import perf_counter

import argparse
import json
import sys

from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(ROOT / "03_src")
)

from common.spark_session import create_spark
from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"

EXPECTED = {

    "raw_rows": 5760000,

    "unique_events": 5702400,

    "duplicate_rows": 57600,

    "meters": 2000,

    "tariffs": 9,

    "ground_truth_rows": 288000,

    "truth_counts": {

        "MISSING": 57600,

        "DUPLICATE": 57600,

        "RESET": 28800,

        "SPIKE": 28800,

        "LATE": 115200

    }

}


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        default="LARGE",
        choices=["LARGE"]
    )

    args = parser.parse_args()

    profile = args.profile

    paths = StoragePaths("HDFS")

    checks = []
    metrics = {}

    error = None
    spark = None

    started = perf_counter()

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    def check(name, condition, detail):

        passed = bool(condition)

        checks.append({

            "check": name,

            "detail": detail,

            "status": (
                "PASS" if passed else "FAIL"
            )

        })

        status = "PASS" if passed else "FAIL"

        print(
            f"[{status}] {name}: {detail}"
        )

        if not passed:
            raise AssertionError(name)

    try:

        spark = create_spark(
            "M15_HDFS_RAW_VALIDATION"
        )

        fs = StorageFileSystem(spark)

        raw_path = paths.dataset(
            profile,
            "raw",
            "reading.parquet"
        )

        meter_path = paths.dataset(
            profile,
            "reference",
            "meter.csv"
        )

        tariff_path = paths.dataset(
            profile,
            "reference",
            "tariff.csv"
        )

        truth_path = paths.dataset(
            profile,
            "ground_truth",
            "anomaly.parquet"
        )

        check(
            "HDFS_SCHEME",
            fs.get_scheme(raw_path) == "hdfs",
            raw_path
        )

        # Read all datasets directly from HDFS.

        raw = spark.read.parquet(raw_path)

        meters = (
            spark.read
            .option("header", True)
            .csv(meter_path)
        )

        tariffs = (
            spark.read
            .option("header", True)
            .csv(tariff_path)
        )

        truth = spark.read.parquet(truth_path)

        print("\n===== RAW SCHEMA =====")

        raw.printSchema()

        required_columns = {

            "event_id",
            "meter_id",
            "event_time",
            "ingest_time",
            "kwh_total"

        }

        check(

            "RAW_SCHEMA",

            set(raw.columns) == required_columns,

            ",".join(raw.columns)

        )

        # Calculate exact counts.

        stats = raw.agg(

            F.count("*").alias(
                "raw_rows"
            ),

            F.countDistinct(
                "event_id"
            ).alias("unique_events"),

            F.countDistinct(
                "meter_id"
            ).alias("meters"),

            F.min(
                "event_time"
            ).alias("min_event_time"),

            F.max(
                "event_time"
            ).alias("max_event_time")

        ).first().asDict()

        stats["duplicate_rows"] = (

            stats["raw_rows"]

            - stats["unique_events"]

        )

        for name in [

            "raw_rows",
            "unique_events",
            "duplicate_rows",
            "meters"

        ]:

            check(

                name.upper(),

                stats[name] == EXPECTED[name],

                str(stats[name])

            )

        meter_count = meters.count()

        check(

            "METER_MASTER_COUNT",

            meter_count == EXPECTED["meters"],

            str(meter_count)

        )

        check(

            "METER_MASTER_UNIQUE",

            meters.select("meter_id")
            .distinct().count() == meter_count,

            str(meter_count)

        )

        tariff_count = tariffs.count()

        check(

            "TARIFF_COUNT",

            tariff_count == EXPECTED["tariffs"],

            str(tariff_count)

        )

        check(

            "TARIFF_UNIQUE_KEY",

            tariffs.select(
                "customer_type",
                "time_band"
            ).distinct().count() == tariff_count,

            "customer_type + time_band"

        )

        truth_count = truth.count()

        check(

            "GROUND_TRUTH_COUNT",

            truth_count == EXPECTED[
                "ground_truth_rows"
            ],

            str(truth_count)

        )

        truth_counts = {

            row["type"]: row["count"]

            for row in (
                truth.groupBy("type")
                .count()
                .collect()
            )

        }

        check(

            "GROUND_TRUTH_DISTRIBUTION",

            truth_counts == EXPECTED[
                "truth_counts"
            ],

            str(truth_counts)

        )

        # Validate foreign keys.

        unknown_meters = (

            raw.select("meter_id")
            .distinct()

            .join(

                F.broadcast(
                    meters.select("meter_id")
                ),

                on="meter_id",

                how="left_anti"

            )

            .count()

        )

        check(

            "METER_FOREIGN_KEY",

            unknown_meters == 0,

            str(unknown_meters)

        )

        # Validate basic reading values.

        invalid_rows = raw.filter(

            F.col("event_id").isNull()

            | (F.col("event_id") <= 0)

            | F.col("meter_id").isNull()

            | (
                F.trim(
                    F.col("meter_id")
                ) == ""
            )

            | F.col("event_time").isNull()

            | F.col("ingest_time").isNull()

            | (
                F.col("ingest_time")
                < F.col("event_time")
            )

            | F.col("kwh_total").isNull()

            | F.isnan("kwh_total")

            | (
                F.abs("kwh_total")
                == float("inf")
            )

            | (F.col("kwh_total") < 0)

        ).count()

        check(

            "RAW_VALUE_VALIDATION",

            invalid_rows == 0,

            str(invalid_rows)

        )

        # Validate storage metadata.

        storage = fs.content_summary(
            raw_path
        )

        check(

            "HDFS_PHYSICAL_STORAGE",

            storage["size_bytes"] > 0

            and storage["file_count"] == 1,

            str(storage)

        )

        raw_parent = paths.dataset(
            profile,
            "raw"
        )

        raw_files = [

            item

            for item in fs.list_status(
                raw_parent
            )

            if item["name"] == "reading.parquet"

        ]

        check(

            "RAW_REPLICATION",

            len(raw_files) == 1

            and raw_files[0]["replication"] == 1,

            str(raw_files)

        )

        # Collect metadata for later benchmark.

        metrics = {

            **stats,

            "meter_master_rows": meter_count,

            "tariff_rows": tariff_count,

            "ground_truth_rows": truth_count,

            "ground_truth_distribution": truth_counts,

            "invalid_rows": invalid_rows,

            "unknown_meters": unknown_meters,

            "spark_input_partitions": (
                raw.rdd.getNumPartitions()
            ),

            "storage": storage,

            "raw_path": raw_path,

            "filesystem": "hdfs"

        }

    except Exception as exc:

        error = str(exc)
        raise

    finally:

        if spark is not None:
            spark.stop()

        passed = sum(

            item["status"] == "PASS"

            for item in checks

        )

        failed = sum(

            item["status"] == "FAIL"

            for item in checks

        )

        expected_checks = 16

        status = (

            "PASS"

            if (

                error is None

                and failed == 0

                and passed == expected_checks

            )

            else "FAIL"

        )

        manifest = {

            "module": "M15.04",

            "profile": profile,

            "expected_checks": expected_checks,

            "executed_checks": len(checks),

            "passed": passed,

            "failed": failed,

            "status": status,

            "error": error,

            "duration_seconds": round(
                perf_counter() - started,
                3
            ),

            "metrics": metrics,

            "checks": checks,

            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat()

        }

        output = (

            EVIDENCE

            / f"hdfs_raw_validation_{profile}.json"

        )

        output.write_text(

            json.dumps(

                manifest,

                indent=2,

                default=str,

                ensure_ascii=False

            ),

            encoding="utf-8"

        )

        print(
            json.dumps(
                manifest,
                indent=2,
                default=str
            )
        )

    if status != "PASS":

        raise RuntimeError(
            "M15.04 validation failed"
        )

    print("M15_04_HDFS_RAW_VALIDATION_PASS")


if __name__ == "__main__":
    main()