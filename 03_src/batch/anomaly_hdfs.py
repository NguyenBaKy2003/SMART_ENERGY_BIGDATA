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

from common.config import load_config
from common.spark_session import create_spark

from batch.anomaly_rules import detect_anomalies
from batch.anomaly_evaluation import evaluate_detector

from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"


DETECTORS = [

    ("is_reset", "RESET", "RESET_DETECTOR"),

    ("capacity_alert", "SPIKE", "CAPACITY_SPIKE"),

    ("statistical_alert", "SPIKE", "STATISTICAL_SPIKE"),

    ("is_power_anomaly", "SPIKE", "COMBINED_POWER")

]


GRAINS = {

    "gold_anomaly_daily": [
        "event_date",
        "zone_id",
        "customer_type"
    ],

    "gold_anomaly_events": [
        "event_id"
    ],

    "gold_anomaly_metrics": [
        "detector"
    ]

}


EXPECTED_COLUMNS = {

    "gold_anomaly_daily": 10,

    "gold_anomaly_events": 38,

    "gold_anomaly_metrics": 9

}


EXPECTED_LARGE_ROWS = {

    "gold_anomaly_daily": 1800,

    "gold_anomaly_events": 237376,

    "gold_anomaly_metrics": 4

}


def save_json(path, data):

    temporary = path.with_suffix(
        path.suffix + ".tmp"
    )

    temporary.write_text(

        json.dumps(
            data,
            indent=2,
            ensure_ascii=False,
            default=str
        ),

        encoding="utf-8"

    )

    temporary.replace(path)


def run_anomaly_hdfs(profile):

    started = time.perf_counter()

    batch_id = str(uuid.uuid4())

    config = load_config()
    rules = config["business_rules"]

    paths = StoragePaths("HDFS")

    source_path = paths.dataset(
        profile, "silver", "consumption"
    )

    truth_path = paths.dataset(
        profile, "ground_truth", "anomaly.parquet"
    )

    anomaly_path = paths.dataset(
        profile, "silver", "anomaly"
    )

    targets = {

        name: paths.dataset(
            profile, "gold", name
        )

        for name in GRAINS

    }

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    run_manifest = (
        EVIDENCE
        / f"anomaly_hdfs_{profile}_{batch_id}.json"
    )

    latest_manifest = (
        EVIDENCE
        / f"anomaly_hdfs_{profile}.json"
    )

    spark = None
    saved = None

    checks = []

    result = {

        "module": "M15.10",

        "legacy_module": "M09",

        "profile": profile,

        "batch_id": batch_id,

        "storage_mode": "HDFS",

        "source_path": source_path,

        "ground_truth_path": truth_path,

        "target_path": anomaly_path,

        "baseline_days": rules["baseline_days"],

        "zscore_threshold": rules["anomaly_zscore"],

        "minimum_samples": 3,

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

        print(f"[{status}] {name}: {detail}")

        if not passed:
            raise AssertionError(name)

    try:

        # 01. Initialize Spark

        init_started = time.perf_counter()

        spark = create_spark(
            f"M15_ANOMALY_HDFS_{profile}"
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
        print("M15.10 ANOMALY DETECTION - HDFS")
        print("=" * 60)

        print("Profile:", profile)
        print("Batch  :", batch_id)
        print("Source :", source_path)
        print("Target :", anomaly_path)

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
            "GROUND_TRUTH_EXISTS",
            fs.exists(truth_path),
            truth_path
        )

        check(

            "HDFS_SCHEME",

            all(

                fs.get_scheme(path) == "hdfs"

                for path in [
                    source_path,
                    truth_path,
                    anomaly_path,
                    *targets.values()
                ]

            ),

            "All input/output paths use HDFS"

        )

        existing = [

            path

            for path in [
                anomaly_path,
                *targets.values()
            ]

            if fs.exists(path)

        ]

        if existing:

            raise FileExistsError(

                "Anomaly output already exists: "

                + ", ".join(existing)

            )

        # 03. Load accepted Consumption manifest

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

            and previous["target_path"] == source_path,

            previous["batch_id"]

        )

        result["consumption_batch_id"] = (
            previous["batch_id"]
        )

        # 04. Read Consumption from HDFS

        source = spark.read.parquet(source_path)

        source_rows = source.count()

        check(

            "SOURCE_ROWS",

            source_rows == previous["rows"],

            source_rows

        )

        # 05. Detect anomalies without Ground Truth

        detected = detect_anomalies(

            source,

            baseline_days=rules["baseline_days"],

            zscore_threshold=rules["anomaly_zscore"],

            minimum_samples=3

        )

        print("\n===== ANOMALY SCHEMA =====")

        detected.printSchema()

        # 06. Write Silver Anomaly directly to HDFS

        write_started = time.perf_counter()

        (

            detected

            .repartition(
                16,
                "event_date"
            )

            .write

            .mode("errorifexists")

            .partitionBy("event_date")

            .parquet(anomaly_path)

        )

        result["silver_write_seconds"] = round(
            time.perf_counter() - write_started,
            3
        )

        print("[PASS] HDFS Silver Anomaly write")

        # 07. Read back Silver Anomaly

        saved = spark.read.parquet(
            anomaly_path
        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        target_rows = saved.count()

        check(
            "ROW_RECONCILIATION",
            target_rows == source_rows,
            target_rows
        )

        check(
            "ANOMALY_COLUMN_COUNT",
            len(saved.columns) == 38,
            len(saved.columns)
        )

        check(

            "UNIQUE_EVENT_ID",

            saved.select("event_id")
            .distinct().count() == target_rows,

            target_rows

        )

        # 08. Business-rule validation

        conditions = {

            "QUALITY_EXCLUSION":

                F.col("is_power_anomaly")

                & (
                    F.col("quality_status") != "VALID"
                ),

            "BASELINE_READINESS":

                F.col("statistical_alert")

                & ~F.col("baseline_ready"),

            "BASELINE_MINIMUM_SAMPLES":

                F.col("baseline_ready")

                & (F.col("baseline_count") < 3),

            "COMBINED_ALERT_CONSISTENCY":

                ~F.col("is_power_anomaly").eqNullSafe(

                    F.col("capacity_alert")

                    | F.col("statistical_alert")

                ),

            "NULL_ANOMALY_TYPE":

                F.col("anomaly_type").isNull()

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

        # 09. Collect anomaly statistics

        flag_columns = {

            "capacity_alerts": "capacity_alert",

            "statistical_alerts": "statistical_alert",

            "power_anomalies": "is_power_anomaly",

            "baseline_ready_rows": "baseline_ready",

            "reset_events": "is_reset",

            "gap_events": "is_gap",

            "late_events": "is_late"

        }

        stats = saved.agg(

            *[

                F.sum(
                    F.col(column).cast("long")
                ).alias(name)

                for name, column
                in flag_columns.items()

            ]

        ).first().asDict()

        check(

            "CAPACITY_ALERT_RECONCILIATION",

            stats["capacity_alerts"]
            == previous["capacity_alerts"],

            stats["capacity_alerts"]

        )

        anomaly_distribution = {

            row["anomaly_type"]: row["count"]

            for row in (

                saved.groupBy("anomaly_type")
                .count()
                .collect()

            )

        }

        check(

            "ANOMALY_TYPE_RECONCILIATION",

            sum(anomaly_distribution.values())
            == target_rows,

            anomaly_distribution

        )

        # 10. Read Ground Truth only after detection

        truth = spark.read.parquet(truth_path)

        truth_rows = truth.count()

        if profile == "LARGE":

            check(
                "GROUND_TRUTH_ROWS",
                truth_rows == 288000,
                truth_rows
            )

        truth_counts = {

            row["type"]: row["count"]

            for row in (

                truth.groupBy("type")
                .count()
                .collect()

            )

        }

        # 11. Evaluate existing M09 detectors

        metrics = [

            evaluate_detector(

                saved,

                truth,

                prediction_column,

                truth_type,

                detector_name

            )

            for (
                prediction_column,
                truth_type,
                detector_name
            ) in DETECTORS

        ]

        for metric in metrics:

            name = metric["detector"]

            check(

                f"{name}_METRIC_RANGE",

                all(

                    0 <= metric[field] <= 1

                    for field in [
                        "precision",
                        "recall",
                        "f1_score"
                    ]

                ),

                "Precision / Recall / F1"

            )

            check(

                f"{name}_TRUTH_RECONCILIATION",

                metric["tp"] + metric["fn"]

                == truth_counts[
                    metric["truth_type"]
                ],

                metric["tp"] + metric["fn"]

            )

            tp = metric["tp"]
            fp = metric["fp"]
            fn = metric["fn"]

            precision = (

                tp / (tp + fp)

                if tp + fp else 0.0

            )

            recall = (

                tp / (tp + fn)

                if tp + fn else 0.0

            )

            f1 = (

                2 * precision * recall
                / (precision + recall)

                if precision + recall

                else 0.0

            )

            check(

                f"{name}_METRIC_FORMULA",

                math.isclose(
                    metric["precision"],
                    precision,
                    abs_tol=1e-12
                )

                and math.isclose(
                    metric["recall"],
                    recall,
                    abs_tol=1e-12
                )

                and math.isclose(
                    metric["f1_score"],
                    f1,
                    abs_tol=1e-12
                ),

                f"F1={f1:.6f}"

            )

        # 12. Build Gold Anomaly datasets

        events = saved.filter(

            F.col("is_power_anomaly")

            | F.col("is_reset")

            | F.col("is_gap")

        )

        daily = saved.groupBy(

            "event_date",
            "zone_id",
            "customer_type"

        ).agg(

            F.count("*").alias(
                "observed_readings"
            ),

            *[

                F.sum(
                    F.col(column).cast("long")
                ).alias(name)

                for name, column
                in flag_columns.items()

                if name != "baseline_ready_rows"

            ]

        )

        metric_df = spark.createDataFrame(metrics)

        datasets = {

            "gold_anomaly_events": events,

            "gold_anomaly_daily": daily,

            "gold_anomaly_metrics": metric_df

        }

        gold_started = time.perf_counter()

        for name, dataset in datasets.items():

            dataset.write.mode(
                "errorifexists"
            ).parquet(targets[name])

            print(f"[PASS] Written {name}")

        result["gold_write_seconds"] = round(
            time.perf_counter() - gold_started,
            3
        )

        # 13. Read back and validate Gold

        output_counts = {}
        inventory = {}

        for name, target in targets.items():

            restored = spark.read.parquet(target)

            row_count = restored.count()

            output_counts[name] = row_count

            if profile == "LARGE":

                check(

                    f"{name}_ROW_COUNT",

                    row_count
                    == EXPECTED_LARGE_ROWS[name],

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
                .distinct().count() == row_count,

                GRAINS[name]

            )

            check(

                f"{name}_SUCCESS_MARKER",

                fs.exists(target + "/_SUCCESS"),

                target

            )

            files = [

                item

                for item in fs.list_status(target)

                if item["name"].endswith(".parquet")

            ]

            check(

                f"{name}_REPLICATION",

                bool(files)

                and all(

                    item["replication"] == 1

                    for item in files

                ),

                len(files)

            )

            inventory[name] = {

                "path": target,

                "rows": row_count,

                "columns": len(restored.columns),

                "grain": GRAINS[name],

                "parquet_files": len(files),

                **fs.content_summary(target)

            }

        # 14. Reconcile daily Gold totals

        saved_daily = spark.read.parquet(
            targets["gold_anomaly_daily"]
        )

        daily_totals = saved_daily.agg(

            F.sum("observed_readings")
            .alias("observed_readings"),

            *[

                F.sum(name).alias(name)

                for name in flag_columns

                if name != "baseline_ready_rows"

            ]

        ).first().asDict()

        check(

            "GOLD_DAILY_ROW_RECONCILIATION",

            daily_totals["observed_readings"]
            == target_rows,

            daily_totals["observed_readings"]

        )

        for name in flag_columns:

            if name == "baseline_ready_rows":
                continue

            check(

                f"GOLD_DAILY_{name.upper()}",

                daily_totals[name] == stats[name],

                daily_totals[name]

            )

        # 15. Reconcile Gold anomaly events

        expected_events = events.count()

        check(

            "GOLD_EVENT_RECONCILIATION",

            output_counts["gold_anomaly_events"]
            == expected_events,

            expected_events

        )

        # 16. Validate evaluation readback

        saved_metrics = {

            row["detector"]: row.asDict()

            for row in spark.read.parquet(

                targets["gold_anomaly_metrics"]

            ).collect()

        }

        check(

            "EVALUATION_DETECTOR_COUNT",

            len(saved_metrics) == len(DETECTORS),

            len(saved_metrics)

        )

        for metric in metrics:

            check(

                f"{metric['detector']}_READBACK",

                saved_metrics.get(
                    metric["detector"]
                ) == metric,

                metric["detector"]

            )

        # 17. Validate Silver physical storage

        partitions = [

            item

            for item in fs.list_status(anomaly_path)

            if (

                item["is_directory"]

                and item["name"].startswith(
                    "event_date="
                )

            )

        ]

        check(

            "SILVER_DATE_PARTITIONS",

            len(partitions)
            == previous["date_partitions"],

            len(partitions)

        )

        silver_files = [

            item

            for partition in partitions

            for item in fs.list_status(
                partition["path"]
            )

            if item["name"].endswith(".parquet")

        ]

        check(

            "SILVER_REPLICATION",

            bool(silver_files)

            and all(

                item["replication"] == 1

                for item in silver_files

            ),

            len(silver_files)

        )

        check(

            "SILVER_SUCCESS_MARKER",

            fs.exists(
                anomaly_path + "/_SUCCESS"
            ),

            anomaly_path

        )

        # 18. Export successful manifest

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

            f"anomaly_{batch_id}.json"

        )

        result.update({

            **stats,

            "filesystem": "hdfs",

            "source_rows": source_rows,

            "target_rows": target_rows,

            "ground_truth_rows": truth_rows,

            "ground_truth_distribution": truth_counts,

            "anomaly_distribution": anomaly_distribution,

            "evaluation": metrics,

            "gold_datasets": output_counts,

            "gold_dataset_count": len(output_counts),

            "total_gold_rows": sum(
                output_counts.values()
            ),

            "gold_inventory": inventory,

            "total_gold_bytes": gold_bytes,

            "total_gold_mib": round(
                gold_bytes / 1024 / 1024,
                4
            ),

            "date_partitions": len(partitions),

            "silver_parquet_files": len(silver_files),

            "silver_storage": fs.content_summary(
                anomaly_path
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

        save_json(run_manifest, result)

        fs.copy_from_local(
            run_manifest,
            hdfs_manifest
        )

        # Only update latest manifest on success.

        save_json(latest_manifest, result)

        print("\n===== ANOMALY HDFS SUMMARY =====")

        print(
            json.dumps(
                result,
                indent=2,
                ensure_ascii=False,
                default=str
            )
        )

        print("M15_10_ANOMALY_HDFS_PASS")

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

    run_anomaly_hdfs(args.profile)