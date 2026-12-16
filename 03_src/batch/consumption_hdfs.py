import argparse
import json
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.config import load_config
from common.spark_session import create_spark

from batch.consumption_rules import calculate_consumption

from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"


def save_json(path, data):

    path.write_text(
        json.dumps(
            data,
            indent=2,
            ensure_ascii=False,
            default=str
        ),
        encoding="utf-8"
    )


def run_consumption_hdfs(profile):

    started = time.perf_counter()

    batch_id = str(uuid.uuid4())

    config = load_config()

    multiplier = config[
        "business_rules"
    ]["capacity_multiplier"]

    paths = StoragePaths("HDFS")

    source_path = paths.dataset(
        profile,
        "silver",
        "quality"
    )

    target_path = paths.dataset(
        profile,
        "silver",
        "consumption"
    )

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    run_manifest = (
        EVIDENCE
        / f"consumption_hdfs_{profile}_{batch_id}.json"
    )

    latest_manifest = (
        EVIDENCE
        / f"consumption_hdfs_{profile}.json"
    )

    checks = []

    spark = None

    result = {
        "module": "M15.07",
        "legacy_module": "M06",
        "profile": profile,
        "batch_id": batch_id,
        "storage_mode": "HDFS",
        "source_path": source_path,
        "target_path": target_path,
        "capacity_multiplier": multiplier,
        "status": "RUNNING"
    }

    def check(name, condition, detail=""):

        passed = bool(condition)

        status = "PASS" if passed else "FAIL"

        checks.append({
            "check": name,
            "status": status,
            "detail": str(detail)
        })

        print(
            f"[{status}] {name}: {detail}"
        )

        if not passed:
            raise AssertionError(name)

    try:

        # 01. Spark initialization.

        init_started = time.perf_counter()

        spark = create_spark(
            f"M15_CONSUMPTION_HDFS_{profile}"
        )

        fs = StorageFileSystem(spark)

        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC"
        )

        result["initialization_seconds"] = round(
            time.perf_counter() - init_started,
            3
        )

        processing_started = time.perf_counter()

        print("=" * 60)
        print("M15.07 SILVER CONSUMPTION - HDFS")
        print("=" * 60)

        print("Profile:", profile)
        print("Batch  :", batch_id)
        print("Source :", source_path)
        print("Target :", target_path)

        # 02. Preflight.

        check(
            "SOURCE_EXISTS",
            fs.exists(source_path),
            source_path
        )

        check(
            "SOURCE_SUCCESS_MARKER",
            fs.exists(source_path + "/_SUCCESS"),
            source_path
        )

        check(
            "SOURCE_HDFS_SCHEME",
            fs.get_scheme(source_path) == "hdfs",
            source_path
        )

        check(
            "TARGET_HDFS_SCHEME",
            fs.get_scheme(target_path) == "hdfs",
            target_path
        )

        # Prevent accidental overwrite.

        if fs.exists(target_path):

            raise FileExistsError(
                f"Output already exists: {target_path}"
            )

        # 03. Load accepted Quality manifest.

        quality_manifest = json.loads(

            (
                EVIDENCE
                / f"quality_hdfs_{profile}.json"
            ).read_text(
                encoding="utf-8-sig"
            )

        )

        check(

            "QUALITY_ACCEPTANCE",

            quality_manifest["status"] == "PASS"

            and quality_manifest["quality_path"]
                == source_path,

            quality_manifest["batch_id"]

        )

        result["quality_batch_id"] = (
            quality_manifest["batch_id"]
        )

        expected_rows = (
            quality_manifest["clean_rows"]
        )

        expected_valid = (
            quality_manifest[
                "quality_status"
            ]["VALID"]
        )

        expected_days = (
            quality_manifest["date_partitions"]
        )

        # 04. Read Silver directly from HDFS.

        source = spark.read.parquet(
            source_path
        )

        source_rows = source.count()

        check(
            "SOURCE_ROW_COUNT",
            source_rows == expected_rows,
            source_rows
        )

        # 05. Reuse existing business rules.

        consumption = calculate_consumption(

            source,

            capacity_multiplier=multiplier

        )

        print("\n===== CONSUMPTION SCHEMA =====")

        consumption.printSchema()

        # 06. Write consumption to HDFS.

        write_started = time.perf_counter()

        (

            consumption

            .repartition(
                16,
                "event_date"
            )

            .write

            .mode("errorifexists")

            .partitionBy("event_date")

            .parquet(target_path)

        )

        result["write_seconds"] = round(
            time.perf_counter() - write_started,
            3
        )

        print("[PASS] HDFS consumption write")

        # 07. Read saved result.

        saved = spark.read.parquet(
            target_path
        )

        stats = saved.agg(

            F.count("*").alias("rows"),

            F.count(
                "consumption_kwh"
            ).alias("valid_intervals"),

            F.sum(
                "consumption_kwh"
            ).alias(
                "total_consumption_kwh"
            ),

            F.sum(
                "gap_kwh"
            ).alias(
                "unallocated_gap_kwh"
            ),

            F.max(
                "average_kw"
            ).alias("max_meter_kw"),

            F.avg(
                "average_kw"
            ).alias("mean_meter_kw"),

            F.sum(
                F.col("capacity_alert")
                .cast("long")
            ).alias("capacity_alerts")

        ).first().asDict()

        # 08. Existing M06 business tests.
        # Evaluate all violation counts in one action.

        conditions = {

            "NEGATIVE_CONSUMPTION":

                F.col("consumption_kwh") < 0,

            "INVALID_INTERVAL_ALLOCATION":

                (
                    F.col("quality_status") != "VALID"
                )

                & (

                    F.col("consumption_kwh")
                    .isNotNull()

                    | F.col("average_kw")
                    .isNotNull()

                ),

            "INCOMPLETE_VALID_INTERVAL":

                (
                    F.col("quality_status") == "VALID"
                )

                & (

                    F.col("consumption_kwh")
                    .isNull()

                    | F.col("average_kw")
                    .isNull()

                ),

            "POWER_FORMULA_ERROR":

                F.abs(

                    F.col("average_kw")

                    * F.col("elapsed_minutes")
                    / 60.0

                    - F.col("consumption_kwh")

                ) > 0.000001,

            "GAP_ALLOCATION_ERROR":

                F.col("is_gap")

                & F.col("consumption_kwh")
                    .isNotNull(),

            "RESET_ALLOCATION_ERROR":

                F.col("is_reset")

                & (

                    F.col("gap_kwh").isNotNull()

                    | F.col("consumption_kwh")
                        .isNotNull()

                ),

            "CAPACITY_ALERT_ERROR":

                ~F.col("capacity_alert").eqNullSafe(

                    F.coalesce(

                        F.col("average_kw")

                        > F.col("capacity_kw")
                            * multiplier,

                        F.lit(False)

                    )

                )

        }

        violations = saved.agg(

            *[

                F.sum(

                    F.when(condition, 1)
                    .otherwise(0)

                ).alias(name)

                for name, condition
                in conditions.items()

            ]

        ).first().asDict()

        check(

            "ROW_RECONCILIATION",

            stats["rows"] == expected_rows,

            stats["rows"]

        )

        for name, count in violations.items():

            check(
                name,
                count == 0,
                f"Violations={count}"
            )

        # 09. Additional HDFS validation.

        check(

            "VALID_INTERVAL_COUNT",

            stats["valid_intervals"]
            == expected_valid,

            stats["valid_intervals"]

        )

        check(

            "CONSUMPTION_COLUMN_COUNT",

            len(saved.columns) == 27,

            len(saved.columns)

        )

        check(

            "UNIQUE_EVENT_ID",

            saved.select("event_id")
            .distinct().count()
            == stats["rows"],

            stats["rows"]

        )

        check(

            "UNIQUE_METER_TIMESTAMP",

            saved.select(
                "meter_id",
                "event_time"
            ).distinct().count()
            == stats["rows"],

            stats["rows"]

        )

        check(

            "POSITIVE_TOTAL_CONSUMPTION",

            stats["total_consumption_kwh"] > 0,

            stats["total_consumption_kwh"]

        )

        # 10. HDFS physical inventory.

        partitions = [

            item

            for item in fs.list_status(target_path)

            if (

                item["is_directory"]

                and item["name"].startswith(
                    "event_date="
                )

            )

        ]

        check(

            "DATE_PARTITIONS",

            len(partitions) == expected_days,

            len(partitions)

        )

        parquet_files = []

        for partition in partitions:

            parquet_files.extend([

                item

                for item in fs.list_status(
                    partition["path"]
                )

                if item["name"].endswith(
                    ".parquet"
                )

            ])

        check(

            "HDFS_PARQUET_FILES",

            bool(parquet_files),

            len(parquet_files)

        )

        check(

            "HDFS_REPLICATION",

            all(

                item["replication"] == 1

                for item in parquet_files

            ),

            "Replication factor = 1"

        )

        check(

            "TARGET_SUCCESS_MARKER",

            fs.exists(
                target_path + "/_SUCCESS"
            ),

            target_path

        )

        storage = fs.content_summary(
            target_path
        )

        processing_seconds = (
            time.perf_counter()
            - processing_started
        )

        # 11. Build successful manifest.

        hdfs_manifest = paths.dataset(

            profile,

            "manifests",

            f"consumption_{batch_id}.json"

        )

        result.update({

            **stats,

            "filesystem": "hdfs",

            "source_rows": source_rows,

            "date_partitions": len(
                partitions
            ),

            "parquet_file_count": len(
                parquet_files
            ),

            "storage": storage,

            "replication": 1,

            "business_tests_passed": 8,

            "executed_checks": len(checks),

            "passed": sum(

                item["status"] == "PASS"

                for item in checks

            ),

            "failed": 0,

            "checks": checks,

            "processing_seconds": round(
                processing_seconds,
                3
            ),

            "duration_seconds": round(
                time.perf_counter() - started,
                3
            ),

            "rows_per_second": round(

                stats["rows"]
                / max(processing_seconds, 0.001),

                2

            ),

            "hdfs_manifest_path": hdfs_manifest,

            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),

            "status": "PASS"

        })

        # 12. Publish acceptance evidence.

        save_json(
            run_manifest,
            result
        )

        fs.copy_from_local(
            run_manifest,
            hdfs_manifest
        )

        # Only update latest after success.

        save_json(
            latest_manifest,
            result
        )

        print(
            "\n===== CONSUMPTION HDFS SUMMARY ====="
        )

        print(
            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            )
        )

        print(
            "M15_07_CONSUMPTION_HDFS_PASS"
        )

    except Exception as exc:

        result.update({

            "status": "FAIL",

            "error": str(exc),

            "executed_checks": len(checks),

            "passed": sum(

                item["status"] == "PASS"

                for item in checks

            ),

            "failed": sum(

                item["status"] == "FAIL"

                for item in checks

            ),

            "checks": checks,

            "duration_seconds": round(
                time.perf_counter() - started,
                3
            ),

            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat()

        })

        save_json(
            run_manifest,
            result
        )

        # Never overwrite the successful manifest.

        raise

    finally:

        if spark is not None:
            spark.stop()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(

        "--profile",

        default="LARGE",

        type=str.upper

    )

    args = parser.parse_args()

    run_consumption_hdfs(
        args.profile
    )