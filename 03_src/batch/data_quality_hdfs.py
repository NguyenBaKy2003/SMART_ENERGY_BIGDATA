import argparse
import json
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F
from pyspark import StorageLevel


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.config import load_config, get_profile
from common.schemas import METER_SCHEMA
from common.spark_session import create_spark

from batch.quality_rules import (
    validate_readings,
    validate_meter,
    deduplicate,
    classify_readings
)

from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"


def read_json_hdfs(spark, path):

    rows = spark.read.text(
        path,
        wholetext=True
    ).collect()

    if len(rows) != 1:
        raise ValueError(
            f"Expected one JSON file: {path}"
        )

    return json.loads(rows[0]["value"])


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


def run_quality_hdfs(profile_name):

    started = time.perf_counter()

    batch_id = str(uuid.uuid4())

    config = load_config()
    profile = get_profile(profile_name)
    rules = config["business_rules"]

    paths = StoragePaths("HDFS")

    bronze_path = paths.dataset(
        profile_name,
        "bronze",
        "reading"
    )

    meter_path = paths.dataset(
        profile_name,
        "reference",
        "meter.csv"
    )

    generator_path = paths.dataset(
        profile_name,
        "manifests",
        "generator_manifest.json"
    )

    quality_path = paths.dataset(
        profile_name,
        "silver",
        "quality"
    )

    quarantine_path = paths.dataset(
        profile_name,
        "quarantine",
        "reading"
    )

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    run_manifest = (
        EVIDENCE
        / f"quality_hdfs_{profile_name}_{batch_id}.json"
    )

    latest_manifest = (
        EVIDENCE
        / f"quality_hdfs_{profile_name}.json"
    )

    checks = []

    spark = None
    validated = None

    result = {
        "module": "M15.06",
        "legacy_module": "M05",
        "profile": profile_name,
        "storage_mode": "HDFS",
        "batch_id": batch_id,
        "source_path": bronze_path,
        "quality_path": quality_path,
        "quarantine_path": quarantine_path,
        "status": "RUNNING"
    }

    def check(name, condition, detail=""):

        passed = bool(condition)

        checks.append({
            "check": name,
            "status": "PASS" if passed else "FAIL",
            "detail": str(detail)
        })

        status = "PASS" if passed else "FAIL"

        print(f"[{status}] {name}: {detail}")

        if not passed:
            raise AssertionError(name)

    try:

        # 01. Initialize Spark

        init_started = time.perf_counter()

        spark = create_spark(
            f"M15_QUALITY_HDFS_{profile_name}"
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
        print("M15.06 SILVER DATA QUALITY - HDFS")
        print("=" * 60)

        print("Profile:", profile_name)
        print("Batch  :", batch_id)
        print("Bronze :", bronze_path)
        print("Silver :", quality_path)

        # 02. Preflight

        check(
            "BRONZE_EXISTS",
            fs.exists(bronze_path),
            bronze_path
        )

        check(
            "BRONZE_SUCCESS_MARKER",
            fs.exists(bronze_path + "/_SUCCESS"),
            bronze_path
        )

        check(
            "METER_MASTER_EXISTS",
            fs.exists(meter_path),
            meter_path
        )

        check(
            "HDFS_SOURCE_SCHEME",
            fs.get_scheme(bronze_path) == "hdfs",
            bronze_path
        )

        check(
            "HDFS_OUTPUT_SCHEME",
            all(
                fs.get_scheme(path) == "hdfs"
                for path in [
                    quality_path,
                    quarantine_path
                ]
            ),
            "Silver and Quarantine"
        )

        # Protect existing output.

        for output in [
            quality_path,
            quarantine_path
        ]:

            if fs.exists(output):

                raise FileExistsError(
                    f"Output already exists: {output}"
                )

        generator = read_json_hdfs(
            spark,
            generator_path
        )

        bronze_manifest = json.loads(
            (
                EVIDENCE
                / f"bronze_hdfs_{profile_name}.json"
            ).read_text(encoding="utf-8-sig")
        )

        check(
            "BRONZE_ACCEPTANCE",
            bronze_manifest["status"] == "PASS"
            and bronze_manifest["target_path"]
                == bronze_path,
            bronze_manifest["batch_id"]
        )

        result["bronze_batch_id"] = (
            bronze_manifest["batch_id"]
        )

        # 03. Read Bronze and Reference from HDFS

        bronze = spark.read.parquet(bronze_path)

        meters = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .schema(METER_SCHEMA)
            .csv(meter_path)
        )

        source_rows = bronze.count()

        check(
            "SOURCE_ROWS",
            source_rows == generator["raw_rows"],
            source_rows
        )

        meter_count = meters.count()

        check(
            "METER_COUNT",
            meter_count == profile["meters"],
            meter_count
        )

        check(
            "METER_UNIQUE_KEY",
            meters.select("meter_id")
            .distinct().count() == meter_count,
            meter_count
        )

        # 04. Validate reading values and meter IDs

        validated = validate_readings(bronze)

        validated = validate_meter(
            validated,
            meters
        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        validated.count()

        invalid = validated.filter(
            F.col("reject_reason").isNotNull()
        )

        valid = validated.filter(
            F.col("reject_reason").isNull()
        )

        # 05. Deduplicate event ID

        clean, duplicate_events = deduplicate(
            valid,
            ["event_id"],
            "DUPLICATE_EVENT_ID"
        )

        # 06. Deduplicate meter and timestamp

        clean, duplicate_times = deduplicate(
            clean,
            ["meter_id", "event_time"],
            "DUPLICATE_METER_TIME"
        )

        # 07. Combine rejected rows

        quarantine = (
            invalid
            .unionByName(duplicate_events)
            .unionByName(duplicate_times)
        )

        quarantine.write.mode(
            "errorifexists"
        ).parquet(quarantine_path)

        print("[PASS] HDFS quarantine write")

        # 08. Join meter attributes

        enriched = clean.drop(
            "reject_reason"
        ).join(
            F.broadcast(meters),
            on="meter_id",
            how="inner"
        )

        # 09. Classify time series

        quality = classify_readings(
            enriched,
            interval_minutes=profile[
                "interval_minutes"
            ],
            gap_multiplier=rules[
                "gap_multiplier"
            ],
            late_threshold_seconds=rules[
                "late_threshold_seconds"
            ]
        )

        print("\n===== SILVER QUALITY SCHEMA =====")

        quality.printSchema()

        # 10. Write Silver directly to HDFS

        (
            quality.repartition(
                16,
                "event_date"
            )
            .write
            .mode("errorifexists")
            .partitionBy("event_date")
            .parquet(quality_path)
        )

        print("[PASS] HDFS silver quality write")

        validated.unpersist()
        validated = None

        # 11. Read saved datasets from HDFS

        saved = spark.read.parquet(
            quality_path
        )

        rejected = spark.read.parquet(
            quarantine_path
        )

        clean_rows = saved.count()

        rejected_rows = rejected.count()

        # 12. Reconcile data

        check(
            "ROW_RECONCILIATION",
            source_rows == (
                clean_rows + rejected_rows
            ),
            f"{source_rows} = "
            f"{clean_rows} + {rejected_rows}"
        )

        check(
            "EXPECTED_UNIQUE_ROWS",
            clean_rows == generator[
                "expected_unique_readings"
            ],
            clean_rows
        )

        check(
            "UNIQUE_EVENT_ID",
            saved.select("event_id")
            .distinct().count() == clean_rows,
            clean_rows
        )

        check(
            "UNIQUE_METER_TIMESTAMP",
            saved.select(
                "meter_id",
                "event_time"
            ).distinct().count() == clean_rows,
            clean_rows
        )

        check(
            "SILVER_COLUMN_COUNT",
            len(saved.columns) == 23,
            len(saved.columns)
        )

        check(
            "QUARANTINE_COLUMN_COUNT",
            len(rejected.columns) == 11,
            len(rejected.columns)
        )

        # 13. Quality distribution

        status_counts = {
            row["quality_status"]: row["count"]
            for row in (
                saved.groupBy("quality_status")
                .count()
                .collect()
            )
        }

        reject_counts = {
            row["reject_reason"]: row["count"]
            for row in (
                rejected.groupBy("reject_reason")
                .count()
                .collect()
            )
        }

        check(
            "QUALITY_STATUS_RECONCILIATION",
            sum(status_counts.values()) == clean_rows,
            status_counts
        )

        check(
            "REJECT_REASON_RECONCILIATION",
            sum(reject_counts.values()) == rejected_rows
            and None not in reject_counts,
            reject_counts
        )

        check(
            "FIRST_READING_COUNT",
            status_counts.get("FIRST", 0)
            == profile["meters"],
            status_counts.get("FIRST", 0)
        )

        check(
            "DUPLICATE_EVENT_COUNT",
            reject_counts.get(
                "DUPLICATE_EVENT_ID", 0
            ) == generator["anomalies"]["DUPLICATE"],
            reject_counts
        )

        check(
            "EXPECTED_QUARANTINE_ROWS",
            rejected_rows
            == generator["anomalies"]["DUPLICATE"],
            rejected_rows
        )

        # 14. Quality statistics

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

        check(
            "LATE_EVENT_COUNT",
            stats["late_events"]
            == generator["anomalies"]["LATE"],
            stats["late_events"]
        )

        # 15. Partition validation

        partitions = [
            item
            for item in fs.list_status(quality_path)
            if (
                item["is_directory"]
                and item["name"].startswith(
                    "event_date="
                )
            )
        ]

        check(
            "SILVER_DATE_PARTITIONS",
            len(partitions) == generator["days"],
            len(partitions)
        )

        # 16. Verify physical HDFS files

        silver_files = []

        for partition in partitions:

            silver_files.extend([
                item
                for item in fs.list_status(
                    partition["path"]
                )
                if item["name"].endswith(".parquet")
            ])

        quarantine_files = [
            item
            for item in fs.list_status(
                quarantine_path
            )
            if item["name"].endswith(".parquet")
        ]

        check(
            "HDFS_PARQUET_FILES",
            bool(silver_files)
            and bool(quarantine_files),
            f"Silver={len(silver_files)}, "
            f"Quarantine={len(quarantine_files)}"
        )

        check(
            "HDFS_REPLICATION",
            all(
                item["replication"] == 1
                for item in (
                    silver_files + quarantine_files
                )
            ),
            "Replication factor = 1"
        )

        # 17. Build manifest

        processing_seconds = (
            time.perf_counter()
            - processing_started
        )

        result.update({

            "filesystem": "hdfs",

            "source_rows": source_rows,

            "clean_rows": clean_rows,

            "quarantine_rows": rejected_rows,

            "quality_status": status_counts,

            "reject_reasons": reject_counts,

            "quality_statistics": stats,

            "date_partitions": len(partitions),

            "silver_parquet_files": len(
                silver_files
            ),

            "quarantine_parquet_files": len(
                quarantine_files
            ),

            "silver_storage": (
                fs.content_summary(quality_path)
            ),

            "quarantine_storage": (
                fs.content_summary(quarantine_path)
            ),

            "replication": 1,

            "processing_seconds": round(
                processing_seconds,
                3
            ),

            "duration_seconds": round(
                time.perf_counter() - started,
                3
            ),

            "rows_per_second": round(
                source_rows
                / max(processing_seconds, 0.001),
                2
            ),

            "executed_checks": len(checks),

            "passed": sum(
                item["status"] == "PASS"
                for item in checks
            ),

            "failed": 0,

            "checks": checks,

            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat()

        })

        # 18. Publish successful manifest

        hdfs_manifest_path = paths.dataset(
            profile_name,
            "manifests",
            f"quality_{batch_id}.json"
        )

        result["hdfs_manifest_path"] = (
            hdfs_manifest_path
        )

        result["status"] = "PASS"

        save_json(run_manifest, result)

        fs.copy_from_local(
            run_manifest,
            hdfs_manifest_path
        )

        # Only publish latest on success.

        save_json(latest_manifest, result)

        print("\n===== SILVER QUALITY SUMMARY =====")

        print(
            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            )
        )

        print("M15_06_SILVER_QUALITY_HDFS_PASS")

    except Exception as exc:

        result.update({
            "status": "FAIL",
            "error": str(exc),
            "checks": checks,
            "executed_checks": len(checks),
            "passed": sum(
                item["status"] == "PASS"
                for item in checks
            ),
            "failed": sum(
                item["status"] == "FAIL"
                for item in checks
            ),
            "duration_seconds": round(
                time.perf_counter() - started,
                3
            ),
            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat()
        })

        save_json(run_manifest, result)

        # Preserve last successful manifest.

        raise

    finally:

        if validated is not None:
            validated.unpersist()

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

    run_quality_hdfs(args.profile)