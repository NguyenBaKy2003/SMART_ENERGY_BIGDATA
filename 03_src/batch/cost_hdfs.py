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

from common.schemas import TARIFF_SCHEMA
from common.spark_session import create_spark

from batch.tariff_rules import calculate_cost
from batch.cost_engine import aggregate_cost

from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"


GRAINS = {

    "gold_cost_daily": [
        "tariff_date"
    ],

    "gold_cost_zone": [
        "tariff_date",
        "zone_id"
    ],

    "gold_cost_customer": [
        "tariff_date",
        "customer_type"
    ],

    "gold_cost_band": [
        "tariff_date",
        "customer_type",
        "time_band"
    ]

}


EXPECTED_COLUMNS = {

    "gold_cost_daily": 4,

    "gold_cost_zone": 5,

    "gold_cost_customer": 5,

    "gold_cost_band": 6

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


def close_enough(a, b, abs_tol=0.01):

    return (
        a is not None
        and b is not None
        and math.isclose(
            float(a),
            float(b),
            rel_tol=1e-9,
            abs_tol=abs_tol
        )
    )


def run_cost_hdfs(profile):

    started = time.perf_counter()

    batch_id = str(uuid.uuid4())

    paths = StoragePaths("HDFS")

    source_path = paths.dataset(
        profile,
        "silver",
        "consumption"
    )

    tariff_path = paths.dataset(
        profile,
        "reference",
        "tariff.csv"
    )

    cost_path = paths.dataset(
        profile,
        "silver",
        "cost"
    )

    targets = {

        name: paths.dataset(
            profile,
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
        / f"cost_hdfs_{profile}_{batch_id}.json"
    )

    latest_manifest = (
        EVIDENCE
        / f"cost_hdfs_{profile}.json"
    )

    spark = None
    saved = None

    checks = []

    result = {

        "module": "M15.09",

        "legacy_module": "M08",

        "profile": profile,

        "batch_id": batch_id,

        "storage_mode": "HDFS",

        "source_path": source_path,

        "tariff_path": tariff_path,

        "target_path": cost_path,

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

        # 01. Initialize Spark.

        init_started = time.perf_counter()

        spark = create_spark(
            f"M15_COST_HDFS_{profile}"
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
        print("M15.09 TARIFF & COST ENGINE - HDFS")
        print("=" * 60)

        print("Profile:", profile)
        print("Batch  :", batch_id)
        print("Source :", source_path)
        print("Target :", cost_path)

        # 02. Preflight validation.

        check(

            "SOURCE_EXISTS",

            fs.exists(source_path),

            source_path

        )

        check(

            "SOURCE_SUCCESS_MARKER",

            fs.exists(
                source_path + "/_SUCCESS"
            ),

            source_path

        )

        check(

            "TARIFF_EXISTS",

            fs.exists(tariff_path),

            tariff_path

        )

        all_paths = [

            source_path,

            tariff_path,

            cost_path,

            *targets.values()

        ]

        check(

            "HDFS_SCHEME",

            all(

                fs.get_scheme(path) == "hdfs"

                for path in all_paths

            ),

            "All input/output paths use HDFS"

        )

        # Protect all existing datasets.

        output_paths = [

            cost_path,

            *targets.values()

        ]

        existing = [

            path

            for path in output_paths

            if fs.exists(path)

        ]

        if existing:

            raise FileExistsError(

                "Cost destinations already exist: "

                + ", ".join(existing)

            )

        # 03. Load accepted Consumption manifest.

        previous = json.loads(

            (
                EVIDENCE
                / f"consumption_hdfs_{profile}.json"
            ).read_text(
                encoding="utf-8-sig"
            )

        )

        check(

            "CONSUMPTION_ACCEPTANCE",

            previous["status"] == "PASS"

            and previous["target_path"]
                == source_path,

            previous["batch_id"]

        )

        result["consumption_batch_id"] = (
            previous["batch_id"]
        )

        expected_rows = previous["rows"]

        expected_energy = previous[
            "total_consumption_kwh"
        ]

        # 04. Read both logical sources from HDFS.

        source = spark.read.parquet(
            source_path
        )

        source_rows = source.count()

        check(

            "SOURCE_ROWS",

            source_rows == expected_rows,

            source_rows

        )

        tariffs = (

            spark.read

            .option("header", True)

            .option("mode", "FAILFAST")

            .schema(TARIFF_SCHEMA)

            .csv(tariff_path)

        )

        tariff_count = tariffs.count()

        check(

            "TARIFF_COUNT",

            tariff_count == 9,

            tariff_count

        )

        check(

            "TARIFF_UNIQUE_KEY",

            tariffs.select(
                "customer_type",
                "time_band"
            ).distinct().count()
            == tariff_count,

            "customer_type + time_band"

        )

        invalid_tariffs = tariffs.filter(

            F.col("customer_type").isNull()

            | F.col("time_band").isNull()

            | F.col("price_vnd_kwh").isNull()

            | (F.col("price_vnd_kwh") <= 0)

        ).count()

        check(

            "TARIFF_VALUE_RANGE",

            invalid_tariffs == 0,

            invalid_tariffs

        )

        # Verify all expected tariff keys.

        expected_keys = {

            (customer, band)

            for customer in [

                "RESIDENTIAL",

                "COMMERCIAL",

                "INDUSTRIAL"

            ]

            for band in [

                "OFF_PEAK",

                "NORMAL",

                "PEAK"

            ]

        }

        actual_keys = {

            (
                row["customer_type"],
                row["time_band"]
            )

            for row in tariffs.select(

                "customer_type",

                "time_band"

            ).collect()

        }

        check(

            "TARIFF_KEY_COVERAGE",

            expected_keys == actual_keys,

            len(actual_keys)

        )

        # 05. Reuse M08 business rules.

        cost = calculate_cost(
            source,
            tariffs
        )

        print("\n===== COST SCHEMA =====")

        cost.printSchema()

        # 06. Write Silver Cost to HDFS.

        write_started = time.perf_counter()

        (

            cost.repartition(
                16,
                "event_date"
            )

            .write

            .mode("errorifexists")

            .partitionBy("event_date")

            .parquet(cost_path)

        )

        result["silver_write_seconds"] = round(
            time.perf_counter() - write_started,
            3
        )

        print("[PASS] HDFS Silver Cost write")

        # 07. Read back from HDFS.

        saved = spark.read.parquet(
            cost_path
        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        target_rows = saved.count()

        check(

            "JOIN_ROW_RECONCILIATION",

            target_rows == source_rows,

            target_rows

        )

        check(

            "COST_COLUMN_COUNT",

            len(saved.columns) == 36,

            len(saved.columns)

        )

        check(

            "UNIQUE_EVENT_ID",

            saved.select("event_id")
            .distinct().count()
            == target_rows,

            target_rows

        )

        # 08. Evaluate business-rule violations.

        conditions = {

            "MISSING_TARIFF":

                F.col("cost_status")
                == "MISSING_TARIFF",

            "NEGATIVE_COST":

                F.col("estimated_cost_vnd") < 0,

            "INVALID_INTERVAL_COST":

                (
                    F.col("cost_status") != "COSTED"
                )

                & F.col(
                    "estimated_cost_vnd"
                ).isNotNull(),

            "COST_FORMULA_ERROR":

                (
                    F.col("cost_status") == "COSTED"
                )

                & (

                    F.col(
                        "estimated_cost_vnd"
                    ).isNull()

                    | F.col(
                        "consumption_kwh"
                    ).isNull()

                    | F.col(
                        "price_vnd_kwh"
                    ).isNull()

                    | (

                        F.abs(

                            F.col("estimated_cost_vnd")

                            - F.col("consumption_kwh")

                            * F.col("price_vnd_kwh")

                        ) > 0.000001

                    )

                ),

            "NULL_COST_STATUS":

                F.col("cost_status").isNull()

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

        for name, count in violations.items():

            check(

                name,

                count == 0,

                f"Violations={count}"

            )

        # 09. Cost statistics.

        stats = saved.agg(

            F.count(
                "estimated_cost_vnd"
            ).alias("costed_intervals"),

            F.sum(
                "estimated_cost_vnd"
            ).alias(
                "total_estimated_cost_vnd"
            ),

            F.sum(
                "consumption_kwh"
            ).alias(
                "observed_consumption_kwh"
            ),

            F.sum(

                F.when(

                    F.col("cost_status")
                    == "COSTED",

                    F.col("consumption_kwh")

                ).otherwise(F.lit(0.0))

            ).alias("costed_kwh"),

            F.sum(

                F.when(

                    F.col("cost_status")
                    != "COSTED",

                    F.coalesce(

                        F.col("consumption_kwh"),

                        F.lit(0.0)

                    )

                ).otherwise(F.lit(0.0))

            ).alias("uncosted_kwh")

        ).first().asDict()

        check(

            "SOURCE_ENERGY_RECONCILIATION",

            close_enough(

                stats["observed_consumption_kwh"],

                expected_energy

            ),

            stats["observed_consumption_kwh"]

        )

        check(

            "COSTED_ENERGY_RECONCILIATION",

            close_enough(

                stats["observed_consumption_kwh"],

                stats["costed_kwh"]
                + stats["uncosted_kwh"]

            ),

            stats["costed_kwh"]
            + stats["uncosted_kwh"]

        )

        status_counts = {

            row["cost_status"]: row["count"]

            for row in (

                saved.groupBy("cost_status")

                .count()

                .collect()

            )

        }

        check(

            "COST_STATUS_RECONCILIATION",

            sum(status_counts.values())
            == source_rows,

            status_counts

        )

        check(

            "COSTED_INTERVAL_RECONCILIATION",

            status_counts.get("COSTED", 0)
            == stats["costed_intervals"],

            stats["costed_intervals"]

        )

        # 10. Create Gold Cost datasets.

        costed = saved.filter(

            F.col("cost_status") == "COSTED"

        )

        datasets = {

            name: aggregate_cost(
                costed,
                keys
            )

            for name, keys in GRAINS.items()

        }

        gold_write_started = time.perf_counter()

        for name, dataset in datasets.items():

            target = targets[name]

            dataset.write.mode(
                "errorifexists"
            ).parquet(target)

            print(f"[PASS] Written {name}")

        result["gold_write_seconds"] = round(
            time.perf_counter()
            - gold_write_started,
            3
        )

        # 11. Validate all four Gold datasets.

        output_counts = {}
        inventory = {}

        # Baseline counts apply to LARGE V1.0.

        expected_gold_rows = {

            "gold_cost_daily": 60,

            "gold_cost_zone": 600,

            "gold_cost_customer": 180,

            "gold_cost_band": 540

        }

        for name, target in targets.items():

            restored = spark.read.parquet(
                target
            )

            row_count = restored.count()

            output_counts[name] = row_count

            if profile == "LARGE":

                check(

                    f"{name}_ROW_COUNT",

                    row_count
                    == expected_gold_rows[name],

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

                restored.select(*GRAINS[name])
                .distinct().count()
                == row_count,

                GRAINS[name]

            )

            check(

                f"{name}_SUCCESS_MARKER",

                fs.exists(target + "/_SUCCESS"),

                target

            )

            totals = restored.agg(

                F.sum(
                    "estimated_cost_vnd"
                ).alias("cost"),

                F.sum(
                    "costed_kwh"
                ).alias("energy"),

                F.sum(
                    "costed_intervals"
                ).alias("intervals")

            ).first().asDict()

            check(

                f"{name}_COST_RECONCILIATION",

                close_enough(

                    totals["cost"],

                    stats["total_estimated_cost_vnd"],

                    abs_tol=1.0

                ),

                totals["cost"]

            )

            check(

                f"{name}_ENERGY_RECONCILIATION",

                close_enough(

                    totals["energy"],

                    stats["costed_kwh"]

                ),

                totals["energy"]

            )

            check(

                f"{name}_INTERVAL_RECONCILIATION",

                totals["intervals"]
                == stats["costed_intervals"],

                totals["intervals"]

            )

            files = [

                item

                for item in fs.list_status(target)

                if (

                    not item["is_directory"]

                    and item["name"].endswith(
                        ".parquet"
                    )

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

                "columns": len(restored.columns),

                "grain": GRAINS[name],

                "parquet_files": len(files),

                **fs.content_summary(target)

            }

        # 12. Verify physical Silver Cost storage.

        partitions = [

            item

            for item in fs.list_status(cost_path)

            if (

                item["is_directory"]

                and item["name"].startswith(
                    "event_date="
                )

            )

        ]

        check(

            "SILVER_COST_PARTITIONS",

            len(partitions)
            == previous["date_partitions"],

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

            "SILVER_COST_REPLICATION",

            bool(parquet_files)

            and all(

                item["replication"] == 1

                for item in parquet_files

            ),

            len(parquet_files)

        )

        check(

            "SILVER_COST_SUCCESS_MARKER",

            fs.exists(cost_path + "/_SUCCESS"),

            cost_path

        )

        # 13. Build final manifest.

        processing_seconds = (

            time.perf_counter()

            - processing_started

        )

        gold_bytes = sum(

            item["size_bytes"]

            for item in inventory.values()

        )

        hdfs_manifest = paths.dataset(

            profile,

            "manifests",

            f"cost_{batch_id}.json"

        )

        result.update({

            **stats,

            "filesystem": "hdfs",

            "source_rows": source_rows,

            "target_rows": target_rows,

            "cost_status": status_counts,

            "tariff_rows": tariff_count,

            "gold_datasets": output_counts,

            "gold_dataset_count": len(
                output_counts
            ),

            "total_gold_rows": sum(
                output_counts.values()
            ),

            "date_partitions": len(partitions),

            "silver_parquet_files": len(
                parquet_files
            ),

            "silver_storage": fs.content_summary(
                cost_path
            ),

            "gold_inventory": inventory,

            "total_gold_bytes": gold_bytes,

            "total_gold_mib": round(
                gold_bytes / 1024 / 1024,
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

                / max(
                    processing_seconds,
                    0.001
                ),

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

        # 14. Publish successful evidence.

        save_json(
            run_manifest,
            result
        )

        fs.copy_from_local(

            run_manifest,

            hdfs_manifest

        )

        # Preserve the last successful manifest.

        save_json(
            latest_manifest,
            result
        )

        print("\n===== COST HDFS SUMMARY =====")

        print(
            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            )
        )

        print("M15_09_COST_HDFS_PASS")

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

        # Do not overwrite successful evidence.

        raise

    finally:

        if saved is not None:
            saved.unpersist()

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

    run_cost_hdfs(args.profile)