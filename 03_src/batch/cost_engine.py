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

from common.config import get_data_path
from common.schemas import TARIFF_SCHEMA
from common.spark_session import create_spark
from batch.tariff_rules import calculate_cost


def aggregate_cost(df, keys):

    return df.groupBy(*keys).agg(

        F.count("*").alias("costed_intervals"),

        F.sum("consumption_kwh").alias(
            "costed_kwh"
        ),

        F.sum("estimated_cost_vnd").alias(
            "estimated_cost_vnd"
        )

    )


def run_cost(profile_name):

    started = time.perf_counter()

    root = get_data_path(profile_name)

    spark = create_spark(
        f"M08_COST_{profile_name}"
    )

    try:

        # 1. Read source data.

        source = spark.read.parquet(

            (root / "silver" / "consumption")
            .as_posix()

        )

        source_rows = source.count()

        tariffs = (

            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .schema(TARIFF_SCHEMA)

            .csv(

                (root / "reference" / "tariff.csv")
                .as_posix()

            )

        )

        # 2. Validate reference table.

        assert tariffs.count() == 9

        assert tariffs.select(

            "customer_type",
            "time_band"

        ).distinct().count() == 9

        assert tariffs.filter(

            F.col("price_vnd_kwh").isNull()
            | (F.col("price_vnd_kwh") <= 0)

        ).count() == 0

        print("[PASS] Tariff reference")

        # 3. Calculate estimated costs.

        cost = calculate_cost(
            source,
            tariffs
        )

        output = root / "silver" / "cost"

        (

            cost.repartition(16, "event_date")
            .write
            .mode("overwrite")
            .partitionBy("event_date")
            .parquet(output.as_posix())

        )

        saved = spark.read.parquet(

            output.as_posix()

        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        assert saved.count() == source_rows

        print("[PASS] Join row reconciliation")

        assert saved.filter(

            F.col("cost_status") == "MISSING_TARIFF"

        ).count() == 0

        print("[PASS] Tariff mapping")

        assert saved.filter(

            F.col("estimated_cost_vnd") < 0

        ).count() == 0

        print("[PASS] Non-negative costs")

        assert saved.filter(

            (F.col("cost_status") != "COSTED")

            & F.col("estimated_cost_vnd").isNotNull()

        ).count() == 0

        print("[PASS] Invalid interval exclusion")

        costed = saved.filter(
            F.col("cost_status") == "COSTED"
        )

        assert costed.filter(

            F.col("estimated_cost_vnd").isNull()

            | (

                F.abs(

                    F.col("estimated_cost_vnd")

                    - F.col("consumption_kwh")
                    * F.col("price_vnd_kwh")

                ) > 0.000001

            )

        ).count() == 0

        print("[PASS] Cost formula")

        # 4. Calculate statistics.

        stats = saved.agg(

            F.count("estimated_cost_vnd").alias(
                "costed_intervals"
            ),

            F.sum("estimated_cost_vnd").alias(
                "total_estimated_cost_vnd"
            ),

            F.sum("consumption_kwh").alias(
                "observed_consumption_kwh"
            ),

            F.sum(

                F.when(

                    F.col("cost_status") == "COSTED",

                    F.col("consumption_kwh")

                )

            ).alias("costed_kwh"),

            F.sum(

                F.when(

                    F.col("cost_status") != "COSTED",

                    F.col("consumption_kwh")

                ).otherwise(F.lit(0.0))

            ).alias("uncosted_kwh")

        ).first().asDict()

        assert math.isclose(

            stats["observed_consumption_kwh"],

            stats["costed_kwh"]
            + stats["uncosted_kwh"],

            rel_tol=1e-9,

            abs_tol=0.01

        )

        # 5. Create Gold datasets.

        datasets = {

            "gold_cost_daily":

                aggregate_cost(
                    costed,
                    ["tariff_date"]
                ),

            "gold_cost_zone":

                aggregate_cost(
                    costed,
                    ["tariff_date", "zone_id"]
                ),

            "gold_cost_customer":

                aggregate_cost(
                    costed,
                    ["tariff_date", "customer_type"]
                ),

            "gold_cost_band":

                aggregate_cost(

                    costed,

                    [
                        "tariff_date",
                        "customer_type",
                        "time_band"
                    ]

                )

        }

        output_counts = {}

        for name, dataset in datasets.items():

            path = root / "gold" / name

            dataset.write.mode(
                "overwrite"
            ).parquet(path.as_posix())

            restored = spark.read.parquet(
                path.as_posix()
            )

            output_counts[name] = restored.count()

            total_cost = restored.agg(

                F.sum("estimated_cost_vnd")

            ).first()[0]

            assert math.isclose(

                total_cost,

                stats["total_estimated_cost_vnd"],

                rel_tol=1e-9,

                abs_tol=1.0

            )

            print(f"[PASS] Cost reconciliation: {name}")

        status_counts = {

            row["cost_status"]: row["count"]

            for row in saved.groupBy(
                "cost_status"
            ).count().collect()

        }

        metadata = {

            "module": "M08",

            "profile": profile_name,

            "source_rows": source_rows,

            **stats,

            "cost_status": status_counts,

            "gold_datasets": output_counts,

            "duration_seconds": round(
                time.perf_counter() - started,
                3
            ),

            "status": "PASS"

        }

        with open(

            root / "gold" / "cost_manifest.json",

            "w",

            encoding="utf-8"

        ) as file:

            json.dump(metadata, file, indent=4)

        print(json.dumps(metadata, indent=4))

        saved.unpersist()

        print(f"M08_{profile_name}_PASS")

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

    run_cost(args.profile)