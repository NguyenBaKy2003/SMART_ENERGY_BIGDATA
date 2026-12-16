import hashlib
import json
import sys
import time

from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from common.schemas import READING_SCHEMA


EVIDENCE = ROOT / "06_tests" / "evidence" / "M16"

DATASETS = {
    "SMALL": {
        "path": ROOT / "04_data" / "SMALL",
        "meters": 200,
        "expected": 576000
    },
    "MEDIUM": {
        "path": ROOT / "04_data" / "MEDIUM",
        "meters": 1000,
        "expected": 2880000
    },
    "LARGE": {
        "path": ROOT / "04_data" / "_benchmark" / "LARGE",
        "meters": 2000,
        "expected": 5760000
    }
}


def sha256_file(path):

    digest = hashlib.sha256()

    with path.open("rb") as stream:
        for chunk in iter(
            lambda: stream.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def save_json(path, payload):

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary = path.with_suffix(".json.tmp")

    temporary.write_text(
        json.dumps(
            payload,
            indent=2,
            ensure_ascii=False,
            default=str
        ),
        encoding="utf-8"
    )

    temporary.replace(path)


def validate_profile(spark, profile, spec):

    started = time.perf_counter()

    folder = spec["path"]

    checks = []
    cached = []
    error = None

    result = {
        "module": "M16.05",
        "profile": profile,
        "path": str(folder)
    }

    def check(name, condition, detail=""):

        passed = bool(condition)

        checks.append({
            "check": name,
            "status": "PASS" if passed else "FAIL",
            "detail": str(detail)
        })

        print(
            f"[{'PASS' if passed else 'FAIL'}] "
            f"{profile}/{name}: {detail}",
            flush=True
        )

        if not passed:
            raise AssertionError(name)

    try:

        manifest = json.loads(
            (folder / "manifest.json").read_text(
                encoding="utf-8-sig"
            )
        )

        expected = spec["expected"]
        meters_expected = spec["meters"]

        expected_anomalies = {
            "MISSING": expected // 100,
            "DUPLICATE": expected // 100,
            "RESET": expected // 200,
            "SPIKE": expected // 200,
            "LATE": expected // 50
        }

        expected_unique = (
            expected - expected_anomalies["MISSING"]
        )

        expected_truth = sum(
            expected_anomalies.values()
        )

        # =============================================
        # 01. Configuration
        # =============================================

        check(
            "GENERATOR_VERSION",
            manifest["generator_version"] == "2.0.0",
            manifest["generator_version"]
        )

        check(
            "MANIFEST_CONFIGURATION",
            manifest["status"] == "PASS"
            and manifest["profile"] == profile
            and manifest["random_seed"] == 42
            and manifest["meters"] == meters_expected
            and manifest["expected_readings"] == expected
            and manifest["days"] == 60
            and manifest["interval_minutes"] == 30
            and manifest["start_date"] == "2026-10-01"
            and manifest["end_exclusive"] == "2026-11-30"
            and manifest["batch_size"] == 100000
            and manifest["anomalies"] == expected_anomalies,
            expected
        )

        # =============================================
        # 02. File integrity
        # =============================================

        expected_files = {
            "raw/reading.parquet",
            "ground_truth/anomaly.parquet",
            "reference/meter.csv",
            "reference/tariff.csv"
        }

        actual_files = {
            item["relative_path"]
            for item in manifest["files"]
        }

        check(
            "FILE_INVENTORY",
            actual_files == expected_files
            and len(manifest["files"]) == 4,
            len(actual_files)
        )

        for item in manifest["files"]:

            path = folder / item["relative_path"]

            check(
                f"SHA256_{item['relative_path']}",
                path.is_file()
                and path.stat().st_size == item["size_bytes"]
                and sha256_file(path) == item["sha256"],
                item["size_bytes"]
            )

        # =============================================
        # 03. Read datasets
        # =============================================

        reading_path = folder / "raw" / "reading.parquet"
        truth_path = folder / "ground_truth" / "anomaly.parquet"

        raw = spark.read.parquet(
            reading_path.as_uri()
        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        cached.append(raw)

        truth = spark.read.parquet(
            truth_path.as_uri()
        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        cached.append(truth)

        # M16_GROUND_TRUTH_SCHEMA_ADAPTER

        expected_truth_schema = {
            "event_id": "bigint",
            "meter_id": "string",
            "start": "timestamp",
            "end": "timestamp",
            "type": "string",
        }

        actual_truth_schema = {
            field.name: field.dataType.simpleString()
            for field in truth.schema.fields
        }

        check(
            "GROUND_TRUTH_PHYSICAL_SCHEMA",
            actual_truth_schema == expected_truth_schema,
            actual_truth_schema,
        )

        # Normalize the label name for validation only.

        truth = truth.withColumnRenamed("type", "anomaly_type")

        meters = spark.read.option(
            "header", True
        ).schema(
            """
            meter_id STRING,
            zone_id STRING,
            customer_type STRING,
            capacity_kw DOUBLE
            """
        ).csv(
            (folder / "reference" / "meter.csv").as_uri()
        )

        tariffs = spark.read.option(
            "header", True
        ).schema(
            """
            customer_type STRING,
            time_band STRING,
            price_vnd_kwh INT
            """
        ).csv(
            (folder / "reference" / "tariff.csv").as_uri()
        )

        # =============================================
        # 04. Schema and row count
        # =============================================

        expected_schema = {
            field.name: field.dataType.simpleString()
            for field in READING_SCHEMA.fields
        }

        actual_schema = {
            field.name: field.dataType.simpleString()
            for field in raw.schema.fields
        }

        check(
            "READING_SCHEMA",
            actual_schema == expected_schema,
            actual_schema
        )

        raw_rows = raw.count()
        truth_rows = truth.count()

        check(
            "RAW_ROWS",
            raw_rows == expected,
            raw_rows
        )

        check(
            "GROUND_TRUTH_ROWS",
            truth_rows == expected_truth,
            truth_rows
        )

        # =============================================
        # 05. Reading data quality
        # =============================================

        invalid = raw.filter(

            F.col("event_id").isNull()

            | (F.col("event_id") <= 0)

            | (F.col("event_id") > expected)

            | F.col("meter_id").isNull()

            | (F.trim("meter_id") == "")

            | F.col("event_time").isNull()

            | F.col("ingest_time").isNull()

            | F.col("kwh_total").isNull()

            | F.isnan("kwh_total")

            | (F.abs(F.col("kwh_total")) == float("inf"))

            | (F.col("kwh_total") < 0)

            | (F.col("ingest_time") < F.col("event_time"))

        ).count()

        check(
            "INVALID_RAW_ROWS",
            invalid == 0,
            invalid
        )

        # =============================================
        # 06. Event ID and duplicates
        # =============================================

        unique_rows = raw.select(
            "event_id"
        ).distinct().count()

        duplicate_rows = raw_rows - unique_rows

        check(
            "UNIQUE_EVENT_IDS",
            unique_rows == expected_unique,
            unique_rows
        )

        check(
            "DUPLICATE_ROWS",
            duplicate_rows == expected_anomalies["DUPLICATE"],
            duplicate_rows
        )

        exact_unique = raw.distinct().count()

        check(
            "EXACT_DUPLICATE_CONTENT",
            exact_unique == expected_unique,
            exact_unique
        )

        missing_rows = expected - unique_rows

        check(
            "MISSING_READINGS",
            missing_rows == expected_anomalies["MISSING"],
            missing_rows
        )

        # =============================================
        # 07. Meter Reference
        # =============================================

        meter_count = meters.count()

        meter_unique = meters.select(
            "meter_id"
        ).distinct().count()

        invalid_meters = meters.filter(

            F.col("meter_id").isNull()

            | F.col("zone_id").isNull()

            | F.col("customer_type").isNull()

            | ~F.col("customer_type").isin(
                "RESIDENTIAL",
                "COMMERCIAL",
                "INDUSTRIAL"
            )

            | F.col("capacity_kw").isNull()

            | F.isnan("capacity_kw")

            | (F.col("capacity_kw") <= 0)

            | (F.abs(F.col("capacity_kw")) == float("inf"))

        ).count()

        check(
            "METER_REFERENCE",
            meter_count == meters_expected
            and meter_unique == meters_expected
            and invalid_meters == 0,
            meter_count
        )

        distribution = {
            row["customer_type"]: row["count"]
            for row in meters.groupBy(
                "customer_type"
            ).count().collect()
        }

        check(
            "CUSTOMER_DISTRIBUTION",
            distribution == {
                "RESIDENTIAL": meters_expected * 60 // 100,
                "COMMERCIAL": meters_expected * 25 // 100,
                "INDUSTRIAL": meters_expected * 15 // 100
            },
            distribution
        )

        zone_count = meters.select(
            "zone_id"
        ).distinct().count()

        check(
            "ZONE_COUNT",
            zone_count == 10,
            zone_count
        )

        unknown_meters = raw.select(
            "meter_id"
        ).distinct().join(

            F.broadcast(
                meters.select("meter_id")
            ),

            "meter_id",
            "left_anti"

        ).count()

        check(
            "READING_METER_FOREIGN_KEY",
            unknown_meters == 0,
            unknown_meters
        )

        # =============================================
        # 08. Tariff Reference
        # =============================================

        tariff_count = tariffs.count()

        tariff_keys = tariffs.select(
            "customer_type",
            "time_band"
        ).distinct().count()

        invalid_tariffs = tariffs.filter(

            F.col("customer_type").isNull()

            | ~F.col("customer_type").isin(
                "RESIDENTIAL",
                "COMMERCIAL",
                "INDUSTRIAL"
            )

            | F.col("time_band").isNull()

            | ~F.col("time_band").isin(
                "NORMAL",
                "PEAK",
                "OFF_PEAK"
            )

            | F.col("price_vnd_kwh").isNull()

            | (F.col("price_vnd_kwh") <= 0)

        ).count()

        check(
            "TARIFF_REFERENCE",
            tariff_count == 9
            and tariff_keys == 9
            and invalid_tariffs == 0,
            tariff_count
        )

        # =============================================
        # 09. UTC timestamp and interval
        # =============================================

        bounds = raw.agg(

            F.date_format(
                F.min("event_time"),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            ).alias("minimum"),

            F.date_format(
                F.max("event_time"),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            ).alias("maximum")

        ).first().asDict()

        check(
            "UTC_TIME_RANGE",
            bounds["minimum"] == "2026-09-30T17:00:00Z"
            and bounds["maximum"] == "2026-11-29T16:30:00Z",
            bounds
        )

        invalid_slots = raw.filter(

            F.pmod(
                F.col("event_time").cast("long"),
                F.lit(1800)
            ) != 0

        ).count()

        check(
            "READING_INTERVAL_ALIGNMENT",
            invalid_slots == 0,
            invalid_slots
        )

        local_days = raw.select(

            F.to_date(

                F.from_utc_timestamp(
                    "event_time",
                    "Asia/Ho_Chi_Minh"
                )

            ).alias("event_date")

        ).distinct().count()

        check(
            "LOCAL_OBSERVATION_DAYS",
            local_days == 60,
            local_days
        )

        # =============================================
        # 10. Ground Truth
        # =============================================

        truth_columns = set(truth.columns)

        check(
            "GROUND_TRUTH_REQUIRED_COLUMNS",
            {
                "event_id",
                "meter_id",
                "anomaly_type"
            }.issubset(truth_columns),
            truth.columns
        )

        truth_distribution = {
            row["anomaly_type"]: row["count"]
            for row in truth.groupBy(
                "anomaly_type"
            ).count().collect()
        }

        check(
            "GROUND_TRUTH_DISTRIBUTION",
            truth_distribution == expected_anomalies,
            truth_distribution
        )

        check(
            "GROUND_TRUTH_UNIQUE_IDS",
            truth.select(
                "event_id"
            ).distinct().count() == truth_rows,
            truth_rows
        )

        invalid_truth = truth.filter(

            F.col("event_id").isNull()

            | (F.col("event_id") <= 0)

            | (F.col("event_id") > expected)

            | F.col("meter_id").isNull()

        ).count()

        check(
            "GROUND_TRUTH_VALID_IDS",
            invalid_truth == 0,
            invalid_truth
        )

        unknown_truth_meters = truth.select(
            "meter_id"
        ).distinct().join(

            F.broadcast(
                meters.select("meter_id")
            ),

            "meter_id",
            "left_anti"

        ).count()

        check(
            "GROUND_TRUTH_METER_FK",
            unknown_truth_meters == 0,
            unknown_truth_meters
        )

        observed_keys = raw.select(
            "event_id",
            "meter_id"
        ).distinct()

        missing_truth = truth.filter(
            F.col("anomaly_type") == "MISSING"
        )

        missing_present = missing_truth.join(
            raw.select("event_id").distinct(),
            "event_id",
            "inner"
        ).count()

        check(
            "MISSING_TRUTH_NOT_IN_RAW",
            missing_present == 0,
            missing_present
        )

        nonmissing_truth = truth.filter(
            F.col("anomaly_type") != "MISSING"
        )

        absent_nonmissing = nonmissing_truth.join(
            observed_keys,
            ["event_id", "meter_id"],
            "left_anti"
        ).count()

        check(
            "NONMISSING_TRUTH_PRESENT",
            absent_nonmissing == 0,
            absent_nonmissing
        )

        # =============================================
        # 11. Duplicate Ground Truth
        # =============================================

        duplicate_ids = raw.groupBy(
            "event_id"
        ).count().filter(
            F.col("count") > 1
        )

        duplicate_truth = truth.filter(
            F.col("anomaly_type") == "DUPLICATE"
        ).select("event_id")

        unmatched_duplicate = duplicate_ids.select(
            "event_id"
        ).join(

            duplicate_truth,
            "event_id",
            "left_anti"

        ).count()

        missing_duplicate = duplicate_truth.join(

            duplicate_ids.select("event_id"),
            "event_id",
            "left_anti"

        ).count()

        invalid_multiplicity = duplicate_ids.filter(
            F.col("count") != 2
        ).count()

        check(
            "DUPLICATE_TRUTH_RECONCILIATION",
            unmatched_duplicate == 0
            and missing_duplicate == 0
            and invalid_multiplicity == 0,
            {
                "unmatched_duplicate": unmatched_duplicate,
                "missing_duplicate": missing_duplicate,
                "invalid_multiplicity": invalid_multiplicity
            }
        )

        # =============================================
        # 12. Late Ground Truth
        # =============================================

        late_ids = raw.filter(

            F.col("ingest_time").cast("long")

            - F.col("event_time").cast("long")

            > 60

        ).select("event_id").distinct()

        late_truth = truth.filter(

            F.col("anomaly_type") == "LATE"

        ).select("event_id")

        late_false_positive = late_ids.join(
            late_truth,
            "event_id",
            "left_anti"
        ).count()

        late_false_negative = late_truth.join(
            late_ids,
            "event_id",
            "left_anti"
        ).count()

        check(
            "LATE_TRUTH_RECONCILIATION",
            late_false_positive == 0
            and late_false_negative == 0,
            {
                "false_positive": late_false_positive,
                "false_negative": late_false_negative
            }
        )

        # =============================================
        # 13. Physical storage metrics
        # =============================================

        parquet = pq.ParquetFile(reading_path)

        check(
            "PARQUET_METADATA_ROWS",
            parquet.metadata.num_rows == raw_rows,
            parquet.metadata.num_rows
        )

        result.update({

            "generator_version": manifest["generator_version"],

            "generator_run_id": manifest["run_id"],

            "random_seed": manifest["random_seed"],

            "meters": meter_count,

            "expected_readings": expected,

            "raw_rows": raw_rows,

            "unique_rows": unique_rows,

            "duplicate_rows": duplicate_rows,

            "missing_rows": missing_rows,

            "ground_truth_rows": truth_rows,

            "anomaly_distribution": truth_distribution,

            "customer_distribution": distribution,

            "zone_count": zone_count,

            "tariff_count": tariff_count,

            "time_range_utc": bounds,

            "raw_size_bytes": reading_path.stat().st_size,

            "raw_size_mib": round(
                reading_path.stat().st_size / 1024**2,
                4
            ),

            "parquet_files": 1,

            "parquet_row_groups": parquet.metadata.num_row_groups,

            "spark_input_partitions": raw.rdd.getNumPartitions(),

            "generation_seconds": manifest["generation_seconds"],

            "source_files": manifest["files"]

        })

    except Exception as exc:

        error = str(exc)

        print(f"[ERROR] {profile}: {error}")

    finally:

        for df in cached:
            df.unpersist()

    passed = sum(
        item["status"] == "PASS"
        for item in checks
    )

    failed = len(checks) - passed

    result.update({

        "executed_checks": len(checks),

        "passed": passed,

        "failed": failed,

        "error": error,

        "checks": checks,

        "duration_seconds": round(
            time.perf_counter() - started,
            3
        ),

        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "status": (
            "PASS"
            if error is None and failed == 0
            else "FAIL"
        )

    })

    save_json(

        EVIDENCE / f"generator_validation_{profile}.json",

        result

    )

    return result


def main():

    started = time.perf_counter()

    spark = create_spark(
        "M16_GENERATOR_VALIDATION"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    results = []

    try:

        for profile, spec in DATASETS.items():

            print("\n" + "=" * 60)
            print(f"VALIDATING {profile}")
            print("=" * 60)

            result = validate_profile(
                spark,
                profile,
                spec
            )

            results.append(result)

    finally:

        spark.stop()

    passed_profiles = sum(
        item["status"] == "PASS"
        for item in results
    )

    executed_checks = sum(
        item["executed_checks"]
        for item in results
    )

    passed_checks = sum(
        item["passed"]
        for item in results
    )

    failed_checks = sum(
        item["failed"]
        for item in results
    )

    summary = {

        "module": "M16.05",

        "expected_profiles": 3,

        "executed_profiles": len(results),

        "passed_profiles": passed_profiles,

        "executed_checks": executed_checks,

        "passed_checks": passed_checks,

        "failed_checks": failed_checks,

        "profiles": results,

        "duration_seconds": round(
            time.perf_counter() - started,
            3
        ),

        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "status": (
            "PASS"
            if passed_profiles == 3
            and failed_checks == 0
            else "FAIL"
        )

    }

    save_json(

        EVIDENCE / "generator_validation_summary.json",

        summary

    )

    print("\n===== GENERATOR VALIDATION SUMMARY =====")

    print("Profiles:", passed_profiles, "/ 3")
    print("Checks  :", executed_checks)
    print("Passed  :", passed_checks)
    print("Failed  :", failed_checks)

    if summary["status"] != "PASS":
        raise RuntimeError(
            "Generator validation failed"
        )

    print("M16_05_FULL_DATASET_VALIDATION_PASS")


if __name__ == "__main__":
    main()