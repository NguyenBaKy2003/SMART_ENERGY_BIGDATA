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
    get_data_path
)

from common.spark_session import create_spark

from batch.anomaly_rules import detect_anomalies

from batch.anomaly_evaluation import evaluate_detector


def run_anomaly(profile_name):

    started = time.perf_counter()

    root = get_data_path(profile_name)

    config = load_config()

    spark = create_spark(

        f"M09_ANOMALY_{profile_name}"

    )

    try:

        source = spark.read.parquet(

            (root / "silver" / "consumption")
            .as_posix()

        )

        source_rows = source.count()

        # 1. Run detection without ground truth.

        result = detect_anomalies(

            source,

            baseline_days=config[
                "business_rules"
            ]["baseline_days"],

            zscore_threshold=config[
                "business_rules"
            ]["anomaly_zscore"],

            minimum_samples=3

        )

        path = root / "silver" / "anomaly"

        (

            result.repartition(16, "event_date")

            .write

            .mode("overwrite")

            .partitionBy("event_date")

            .parquet(path.as_posix())

        )

        saved = spark.read.parquet(

            path.as_posix()

        ).persist(

            StorageLevel.MEMORY_AND_DISK

        )

        assert saved.count() == source_rows

        print("[PASS] Row reconciliation")

        assert saved.filter(

            F.col("is_power_anomaly")

            & (F.col("quality_status") != "VALID")

        ).count() == 0

        print("[PASS] Quality exclusion")

        assert saved.filter(

            F.col("statistical_alert")

            & ~F.col("baseline_ready")

        ).count() == 0

        print("[PASS] Baseline readiness")

        # 2. Evaluate using ground truth.

        truth = spark.read.parquet(

            (
                root / "ground_truth"
                / "anomaly.parquet"
            ).as_posix()

        )

        metrics = [

            evaluate_detector(

                saved,
                truth,
                "is_reset",
                "RESET",
                "RESET_DETECTOR"

            ),

            evaluate_detector(

                saved,
                truth,
                "capacity_alert",
                "SPIKE",
                "CAPACITY_SPIKE"

            ),

            evaluate_detector(

                saved,
                truth,
                "statistical_alert",
                "SPIKE",
                "STATISTICAL_SPIKE"

            ),

            evaluate_detector(

                saved,
                truth,
                "is_power_anomaly",
                "SPIKE",
                "COMBINED_POWER"

            )

        ]

        for metric in metrics:

            assert 0 <= metric["precision"] <= 1

            assert 0 <= metric["recall"] <= 1

            assert 0 <= metric["f1_score"] <= 1

            print(

                metric["detector"],

                "Precision:",
                round(metric["precision"], 4),

                "Recall:",
                round(metric["recall"], 4),

                "F1:",
                round(metric["f1_score"], 4)

            )

        # 3. Gold anomaly events.

        alerts = saved.filter(

            F.col("is_power_anomaly")

            | F.col("is_reset")

            | F.col("is_gap")

        )

        alerts_path = (

            root / "gold" / "gold_anomaly_events"

        )

        alerts.write.mode(

            "overwrite"

        ).parquet(alerts_path.as_posix())

        # 4. Gold daily anomaly statistics.

        daily = saved.groupBy(

            "event_date",

            "zone_id",

            "customer_type"

        ).agg(

            F.count("*").alias("observed_readings"),

            F.sum(

                F.col("capacity_alert").cast("long")

            ).alias("capacity_alerts"),

            F.sum(

                F.col("statistical_alert").cast("long")

            ).alias("statistical_alerts"),

            F.sum(

                F.col("is_power_anomaly").cast("long")

            ).alias("power_anomalies"),

            F.sum(

                F.col("is_reset").cast("long")

            ).alias("reset_events"),

            F.sum(

                F.col("is_gap").cast("long")

            ).alias("gap_events"),

            F.sum(

                F.col("is_late").cast("long")

            ).alias("late_events")

        )

        daily.write.mode(

            "overwrite"

        ).parquet(

            (

                root / "gold" / "gold_anomaly_daily"

            ).as_posix()

        )

        # 5. Save evaluation metrics.

        spark.createDataFrame(metrics).write.mode(

            "overwrite"

        ).parquet(

            (

                root / "gold" / "gold_anomaly_metrics"

            ).as_posix()

        )

        # 6. Reconcile alert statistics.

        stats = saved.agg(

            F.sum(

                F.col("capacity_alert").cast("long")

            ).alias("capacity_alerts"),

            F.sum(

                F.col("statistical_alert").cast("long")

            ).alias("statistical_alerts"),

            F.sum(

                F.col("is_power_anomaly").cast("long")

            ).alias("power_anomalies"),

            F.sum(

                F.col("baseline_ready").cast("long")

            ).alias("baseline_ready_rows"),

            F.sum(

                F.col("is_reset").cast("long")

            ).alias("reset_events")

        ).first().asDict()

        metadata = {

            "module": "M09",

            "profile": profile_name,

            "source_rows": source_rows,

            **stats,

            "evaluation": metrics,

            "duration_seconds": round(

                time.perf_counter() - started,

                3

            ),

            "status": "PASS"

        }

        with open(

            root / "gold" / "anomaly_manifest.json",

            "w",

            encoding="utf-8"

        ) as file:

            json.dump(metadata, file, indent=4)

        print(json.dumps(metadata, indent=4))

        saved.unpersist()

        print(f"M09_{profile_name}_PASS")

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

    run_anomaly(args.profile)