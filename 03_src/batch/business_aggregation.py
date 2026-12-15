import argparse
import json
import math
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

from batch.aggregation_rules import (
    aggregate_consumption,
    build_meter_daily,
    build_zone_interval,
    build_zone_peak
)
def write_gold(df, root, name):

    path = root / "gold" / name

    df.write.mode(
        "overwrite"
    ).parquet(path.as_posix())

    print(f"[PASS] Written {name}")

    return path

def run_aggregation(profile_name):

    started = time.perf_counter()

    config = load_config()
    profile = get_profile(profile_name)
    root = get_data_path(profile_name)

    with open(
        root / "silver" / "consumption_manifest.json",
        encoding="utf-8"
    ) as file:

        manifest = json.load(file)

    assert manifest["status"] == "PASS"

    spark = create_spark(
        f"M07_GOLD_{profile_name}"
    )

    try:

        df = spark.read.parquet(

            (
                root / "silver" / "consumption"
            ).as_posix()

        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        source_rows = df.count()

        assert source_rows == manifest["rows"]

        meters = (

            spark.read

            .option("header", True)

            .schema(METER_SCHEMA)

            .csv(

                (
                    root / "reference" / "meter.csv"
                ).as_posix()

            )

        )

        # 1. Daily consumption.

        daily = aggregate_consumption(
            df,
            ["event_date"]
        )

        # 2. Zone daily.

        zone_daily = aggregate_consumption(
            df,
            ["event_date", "zone_id"]
        )

        # 3. Customer daily.

        customer_daily = aggregate_consumption(
            df,
            ["event_date", "customer_type"]
        )

        # 4. Meter daily coverage.

        meter_daily = build_meter_daily(

            df,

            meters,

            spark,

            str(config["simulation"]["start_date"]),

            profile["days"],

            profile["interval_minutes"]

        )

        # 5. Zone interval demand.

        zone_interval = build_zone_interval(
            df,
            meters
        )

        # 6. Daily peak.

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

        output_counts = {}

        for name, dataset in datasets.items():

            path = write_gold(
                dataset,
                root,
                name
            )

            restored = spark.read.parquet(
                path.as_posix()
            )

            output_counts[name] = restored.count()

            print(
                f"{name}: {output_counts[name]:,} rows"
            )

        df.unpersist()
        # Validate aggregation totals.

        expected_total = manifest[
            "total_consumption_kwh"
        ]

        for name in [

            "gold_daily",

            "gold_zone_daily",

            "gold_customer_daily",

            "gold_meter_daily"

        ]:

            saved = spark.read.parquet(

                (root / "gold" / name).as_posix()

            )

            actual_total = saved.agg(

                F.sum("total_consumption_kwh")

            ).first()[0]

            assert math.isclose(

                actual_total,

                expected_total,

                rel_tol=1e-9,

                abs_tol=0.01

            ), name

            print(f"[PASS] Energy reconciliation: {name}")

        # Validate expected calendar.

        saved_meter = spark.read.parquet(

            (
                root / "gold" / "gold_meter_daily"
            ).as_posix()

        )

        assert output_counts["gold_meter_daily"] == (

            profile["meters"] * profile["days"]

        )

        assert saved_meter.filter(

            F.col("missing_readings") < 0

        ).count() == 0

        coverage = saved_meter.agg(

            F.sum("expected_readings").alias(
                "expected_readings"
            ),

            F.sum("observed_readings").alias(
                "observed_readings"
            ),

            F.sum("missing_readings").alias(
                "missing_readings"
            ),

            F.sum("valid_intervals").alias(
                "valid_intervals"
            )

        ).first().asDict()

        assert coverage["observed_readings"] == source_rows

        assert coverage["expected_readings"] == (

            coverage["observed_readings"]
            + coverage["missing_readings"]

        )

        print("[PASS] Reading coverage reconciliation")

        # Validate zone peak uniqueness and coverage.

        saved_peak = spark.read.parquet(

            (
                root / "gold" / "gold_zone_peak"
            ).as_posix()

        )

        assert saved_peak.filter(

            F.col("meter_coverage") < 0.95

        ).count() == 0

        assert saved_peak.select(

            "zone_id",
            "event_date"

        ).distinct().count() == output_counts[
            "gold_zone_peak"
        ]

        print("[PASS] Peak coverage and grain")

        seconds = time.perf_counter() - started

        metadata = {

            "module": "M07",

            "profile": profile_name,

            "source_rows": source_rows,

            "gold_datasets": output_counts,

            "coverage": coverage,

            "missing_rate": (

                coverage["missing_readings"]
                / coverage["expected_readings"]

            ),

            "total_consumption_kwh": expected_total,

            "duration_seconds": round(seconds, 3),

            "status": "PASS"

        }

        with open(

            root / "gold" / "aggregation_manifest.json",

            "w",

            encoding="utf-8"

        ) as file:

            json.dump(metadata, file, indent=4)

        print(json.dumps(metadata, indent=4))

        print(f"\nM07_{profile_name}_PASS")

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

    run_aggregation(args.profile)