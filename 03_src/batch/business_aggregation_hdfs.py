import argparse
import json
import math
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

from batch.aggregation_rules import (
    aggregate_consumption,
    build_meter_daily,
    build_zone_interval,
    build_zone_peak
)

from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"


GRAINS = {
    "gold_daily": [
        "event_date"
    ],
    "gold_zone_daily": [
        "event_date", "zone_id"
    ],
    "gold_customer_daily": [
        "event_date", "customer_type"
    ],
    "gold_meter_daily": [
        "meter_id", "event_date"
    ],
    "gold_zone_interval": [
        "zone_id", "event_time"
    ],
    "gold_zone_peak": [
        "zone_id", "event_date"
    ]
}


EXPECTED_COLUMNS = {
    "gold_daily": 11,
    "gold_zone_daily": 12,
    "gold_customer_daily": 12,
    "gold_meter_daily": 13,
    "gold_zone_interval": 11,
    "gold_zone_peak": 9
}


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


def run_aggregation_hdfs(profile_name):

    started = time.perf_counter()

    batch_id = str(uuid.uuid4())

    config = load_config()
    profile = get_profile(profile_name)

    paths = StoragePaths("HDFS")

    source_path = paths.dataset(
        profile_name,
        "silver",
        "consumption"
    )

    meter_path = paths.dataset(
        profile_name,
        "reference",
        "meter.csv"
    )

    targets = {
        name: paths.dataset(
            profile_name,
            "gold",
            name
        )
        for name in GRAINS
    }

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    run_manifest = (
        EVIDENCE
        / f"aggregation_hdfs_{profile_name}_{batch_id}.json"
    )

    latest_manifest = (
        EVIDENCE
        / f"aggregation_hdfs_{profile_name}.json"
    )

    spark = None
    df = None

    checks = []

    result = {
        "module": "M15.08",
        "legacy_module": "M07",
        "profile": profile_name,
        "batch_id": batch_id,
        "storage_mode": "HDFS",
        "source_path": source_path,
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

        # 01. Initialize Spark

        init_started = time.perf_counter()

        spark = create_spark(
            f"M15_GOLD_HDFS_{profile_name}"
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
        print("M15.08 GOLD BUSINESS AGGREGATION - HDFS")
        print("=" * 60)

        print("Profile:", profile_name)
        print("Batch  :", batch_id)
        print("Source :", source_path)

        # 02. Preflight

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
            "METER_MASTER_EXISTS",
            fs.exists(meter_path),
            meter_path
        )

        check(
            "SOURCE_HDFS_SCHEME",
            fs.get_scheme(source_path) == "hdfs"
            and fs.get_scheme(meter_path) == "hdfs",
            source_path
        )

        check(
            "TARGET_HDFS_SCHEME",
            all(
                fs.get_scheme(path) == "hdfs"
                for path in targets.values()
            ),
            "All six Gold destinations"
        )

        # Check all destinations before writing.

        existing = [
            path
            for path in targets.values()
            if fs.exists(path)
        ]

        if existing:

            raise FileExistsError(
                "Gold destinations already exist: "
                + ", ".join(existing)
            )

        # 03. Load accepted Consumption manifest

        manifest = json.loads(
            (
                EVIDENCE
                / f"consumption_hdfs_{profile_name}.json"
            ).read_text(
                encoding="utf-8-sig"
            )
        )

        check(
            "CONSUMPTION_ACCEPTANCE",
            manifest["status"] == "PASS"
            and manifest["target_path"] == source_path,
            manifest["batch_id"]
        )

        result["consumption_batch_id"] = (
            manifest["batch_id"]
        )

        expected_total = manifest[
            "total_consumption_kwh"
        ]

        # 04. Read source data from HDFS

        df = spark.read.parquet(
            source_path
        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        source_rows = df.count()

        check(
            "SOURCE_ROWS",
            source_rows == manifest["rows"],
            source_rows
        )

        meters = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .schema(METER_SCHEMA)
            .csv(meter_path)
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

        zone_count = (
            meters.select("zone_id")
            .distinct().count()
        )

        customer_count = (
            meters.select("customer_type")
            .distinct().count()
        )

        # 05. Reuse existing business rules

        daily = aggregate_consumption(
            df,
            ["event_date"]
        )

        zone_daily = aggregate_consumption(
            df,
            ["event_date", "zone_id"]
        )

        customer_daily = aggregate_consumption(
            df,
            ["event_date", "customer_type"]
        )

        meter_daily = build_meter_daily(
            df,
            meters,
            spark,
            str(
                config["simulation"]["start_date"]
            ),
            profile["days"],
            profile["interval_minutes"]
        )

        zone_interval = build_zone_interval(
            df,
            meters
        )

        zone_peak = build_zone_peak(
            zone_interval,
            minimum_coverage=0.95
        )

        datasets = {

            "gold_daily": daily,

            "gold_zone_daily": zone_daily,

            "gold_customer_daily": customer_daily,

            "gold_meter_daily": meter_daily,

            "gold_zone_interval": zone_interval,

            "gold_zone_peak": zone_peak

        }

        # Expected row counts for the accepted
        # synthetic dataset with complete zone/time coverage.

        days = profile["days"]

        slots_per_day = (
            1440 // profile["interval_minutes"]
        )

        expected_counts = {

            "gold_daily": days,

            "gold_zone_daily":
                days * zone_count,

            "gold_customer_daily":
                days * customer_count,

            "gold_meter_daily":
                days * meter_count,

            "gold_zone_interval":
                days * zone_count * slots_per_day,

            "gold_zone_peak":
                days * zone_count

        }

        output_counts = {}

        inventory = {}

        # 06. Write six Gold datasets to HDFS

        write_started = time.perf_counter()

        for name, dataset in datasets.items():

            target = targets[name]

            print("\n" + "=" * 60)
            print("Writing:", name)
            print("Target :", target)

            (
                dataset.write
                .mode("errorifexists")
                .parquet(target)
            )

            print(f"[PASS] Written {name}")

        result["write_seconds"] = round(
            time.perf_counter() - write_started,
            3
        )

        df.unpersist()
        df = None

        # 07. Read back and validate Gold datasets

        for name, target in targets.items():

            restored = spark.read.parquet(
                target
            )

            grain = GRAINS[name]

            row_count = restored.count()

            output_counts[name] = row_count

            check(
                f"{name}_ROW_COUNT",
                row_count == expected_counts[name],
                row_count
            )

            check(
                f"{name}_COLUMN_COUNT",
                len(restored.columns)
                == EXPECTED_COLUMNS[name],
                len(restored.columns)
            )

            check(
                f"{name}_UNIQUE_GRAIN",
                restored.select(*grain)
                .distinct().count() == row_count,
                grain
            )

            check(
                f"{name}_SUCCESS_MARKER",
                fs.exists(target + "/_SUCCESS"),
                target
            )

            files = [
                item
                for item in fs.list_status(target)
                if (
                    not item["is_directory"]
                    and item["name"].endswith(".parquet")
                )
            ]

            check(
                f"{name}_REPLICATION",
                bool(files)
                and all(
                    item["replication"] == 1
                    for item in files
                ),
                f"{len(files)} Parquet files"
            )

            inventory[name] = {

                "path": target,

                "rows": row_count,

                "columns": len(
                    restored.columns
                ),

                "grain": grain,

                "parquet_files": len(files),

                "spark_input_partitions":
                    restored.rdd.getNumPartitions(),

                **fs.content_summary(target)

            }

        # 08. Reconcile energy totals

        energy_totals = {}

        for name in [

            "gold_daily",

            "gold_zone_daily",

            "gold_customer_daily",

            "gold_meter_daily"

        ]:

            saved = spark.read.parquet(
                targets[name]
            )

            actual_total = saved.agg(
                F.sum("total_consumption_kwh")
            ).first()[0]

            check(
                f"{name}_ENERGY_RECONCILIATION",
                actual_total is not None
                and math.isclose(
                    actual_total,
                    expected_total,
                    rel_tol=1e-9,
                    abs_tol=0.01
                ),
                actual_total
            )

            energy_totals[name] = actual_total

        # 09. Validate meter coverage

        saved_meter = spark.read.parquet(
            targets["gold_meter_daily"]
        )

        invalid_coverage = saved_meter.filter(

            (F.col("missing_readings") < 0)

            | (F.col("reading_coverage") < 0)

            | (F.col("reading_coverage") > 1)

            | (
                F.col("valid_slot_coverage")
                > F.col("reading_coverage")
            )

        ).count()

        check(
            "METER_COVERAGE_RANGE",
            invalid_coverage == 0,
            invalid_coverage
        )

        coverage = saved_meter.agg(

            F.sum("expected_readings")
            .alias("expected_readings"),

            F.sum("observed_readings")
            .alias("observed_readings"),

            F.sum("missing_readings")
            .alias("missing_readings"),

            F.sum("valid_intervals")
            .alias("valid_intervals")

        ).first().asDict()

        check(
            "EXPECTED_READING_COUNT",
            coverage["expected_readings"]
            == meter_count * days * slots_per_day,
            coverage["expected_readings"]
        )

        check(
            "OBSERVED_READING_COUNT",
            coverage["observed_readings"]
            == source_rows,
            coverage["observed_readings"]
        )

        check(
            "READING_COVERAGE_RECONCILIATION",
            coverage["expected_readings"]
            == (
                coverage["observed_readings"]
                + coverage["missing_readings"]
            ),
            coverage
        )

        check(
            "VALID_INTERVAL_RECONCILIATION",
            coverage["valid_intervals"]
            == manifest["valid_intervals"],
            coverage["valid_intervals"]
        )

        # 10. Validate zone peaks

        saved_peak = spark.read.parquet(
            targets["gold_zone_peak"]
        )

        invalid_peaks = saved_peak.filter(

            F.col("meter_coverage").isNull()

            | (F.col("meter_coverage") < 0.95)

            | (F.col("meter_coverage") > 1)

            | F.col("peak_demand_kw").isNull()

            | (F.col("peak_demand_kw") < 0)

        ).count()

        check(
            "PEAK_COVERAGE",
            invalid_peaks == 0,
            invalid_peaks
        )

        # Verify the selected peak against
        # the maximum eligible coincident demand.

        saved_interval = spark.read.parquet(
            targets["gold_zone_interval"]
        )

        expected_peak = saved_interval.filter(

            (F.col("meter_coverage") >= 0.95)

            & F.col("observed_zone_kw").isNotNull()

        ).groupBy(

            "zone_id",
            "event_date"

        ).agg(

            F.max("observed_zone_kw")
            .alias("expected_peak_kw")

        )

        peak_errors = saved_peak.join(

            expected_peak,

            ["zone_id", "event_date"],

            "full"

        ).filter(

            F.col("peak_demand_kw").isNull()

            | F.col("expected_peak_kw").isNull()

            | (

                F.abs(

                    F.col("peak_demand_kw")

                    - F.col("expected_peak_kw")

                ) > 0.000001

            )

        ).count()

        check(
            "COINCIDENT_PEAK_RECONCILIATION",
            peak_errors == 0,
            peak_errors
        )

        maximum_peak = (
            saved_peak
            .orderBy(
                F.col("peak_demand_kw").desc(),
                "zone_id",
                "event_date"
            )
            .first()
            .asDict()
        )

        # 11. Build final acceptance manifest

        processing_seconds = (
            time.perf_counter()
            - processing_started
        )

        total_bytes = sum(
            item["size_bytes"]
            for item in inventory.values()
        )

        hdfs_manifest = paths.dataset(

            profile_name,

            "manifests",

            f"aggregation_{batch_id}.json"

        )

        result.update({

            "filesystem": "hdfs",

            "source_rows": source_rows,

            "gold_datasets": output_counts,

            "gold_dataset_count": len(output_counts),

            "total_gold_rows": sum(
                output_counts.values()
            ),

            "coverage": coverage,

            "missing_rate": (
                coverage["missing_readings"]
                / coverage["expected_readings"]
            ),

            "reading_coverage": (
                coverage["observed_readings"]
                / coverage["expected_readings"]
            ),

            "valid_slot_coverage": (
                coverage["valid_intervals"]
                / coverage["expected_readings"]
            ),

            "total_consumption_kwh": expected_total,

            "energy_reconciliation": energy_totals,

            "maximum_zone_peak": maximum_peak,

            "gold_inventory": inventory,

            "total_gold_bytes": total_bytes,

            "total_gold_mib": round(
                total_bytes / 1024 / 1024,
                4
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

            "hdfs_manifest_path": hdfs_manifest,

            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),

            "status": "PASS"

        })

        # 12. Publish acceptance evidence

        save_json(run_manifest, result)

        fs.copy_from_local(
            run_manifest,
            hdfs_manifest
        )

        # Update latest successful manifest only.

        save_json(latest_manifest, result)

        print("\n===== GOLD HDFS SUMMARY =====")

        print(
            json.dumps(
                result,
                indent=2,
                default=str,
                ensure_ascii=False
            )
        )

        print(
            "M15_08_GOLD_AGGREGATION_HDFS_PASS"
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

        save_json(run_manifest, result)

        raise

    finally:

        if df is not None:
            df.unpersist()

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

    run_aggregation_hdfs(
        args.profile
    )