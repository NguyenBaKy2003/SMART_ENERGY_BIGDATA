import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType
)


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(ROOT / "03_src")
)

from common.config import (
    get_profile,
    get_data_path
)


def main():

    spark = (
        SparkSession.builder
        .appName("M02_REFERENCE_VALIDATION")
        .master("local[2]")
        .config(
            "spark.driver.memory",
            "2g"
        )
        .config(
            "spark.sql.shuffle.partitions",
            "4"
        )
        .config(
            "spark.sql.session.timeZone",
            "UTC"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    meter_schema = StructType([

        StructField(
            "meter_id",
            StringType(),
            False
        ),

        StructField(
            "zone_id",
            StringType(),
            False
        ),

        StructField(
            "customer_type",
            StringType(),
            False
        ),

        StructField(
            "capacity_kw",
            DoubleType(),
            False
        )

    ])

    tariff_schema = StructType([

        StructField(
            "customer_type",
            StringType(),
            False
        ),

        StructField(
            "time_band",
            StringType(),
            False
        ),

        StructField(
            "price_vnd_kwh",
            IntegerType(),
            False
        )

    ])

    try:

        for profile_name in [
            "DEV",
            "TEST",
            "LARGE"
        ]:

            print(
                f"\n===== PROFILE {profile_name} ====="
            )

            data_path = (
                get_data_path(profile_name)
                / "reference"
            )

            meters = (
                spark.read
                .option("header", True)
                .option("mode", "FAILFAST")
                .schema(meter_schema)
                .csv(
                    (data_path / "meter.csv")
                    .as_posix()
                )
            )

            tariffs = (
                spark.read
                .option("header", True)
                .option("mode", "FAILFAST")
                .schema(tariff_schema)
                .csv(
                    (data_path / "tariff.csv")
                    .as_posix()
                )
            )

            profile = get_profile(
                profile_name
            )

            expected = profile["meters"]

            print("===== SCHEMA =====")

            meters.printSchema()

            assert meters.count() == expected

            assert (
                meters
                .select("meter_id")
                .distinct()
                .count()
            ) == expected

            invalid_meters = meters.filter(

                F.col("meter_id").isNull()

                | F.col("zone_id").isNull()

                | F.col("customer_type").isNull()

                | F.col("capacity_kw").isNull()

                | F.isnan("capacity_kw")

                | (F.col("capacity_kw") <= 0)

                | (
                    F.abs(F.col("capacity_kw"))
                    == float("inf")
                )
            ).count()

            assert invalid_meters == 0

            assert tariffs.count() == 9

            assert (
                tariffs
                .select(
                    "customer_type",
                    "time_band"
                )
                .distinct()
                .count()
            ) == 9

            assert tariffs.filter(

                F.col("price_vnd_kwh").isNull()

                | (F.col("price_vnd_kwh") <= 0)

            ).count() == 0

            print("===== CUSTOMER SUMMARY =====")

            (
                meters.groupBy("customer_type")
                .agg(
                    F.count("*").alias("meters"),

                    F.round(
                        F.avg("capacity_kw"), 2
                    ).alias("avg_capacity_kw")
                )
                .show()
            )

            print("===== ZONE SUMMARY =====")

            (
                meters.groupBy("zone_id")
                .count()
                .orderBy("zone_id")
                .show()
            )

            # Check reference join coverage

            joined = meters.join(

                F.broadcast(tariffs),

                on="customer_type",

                how="left"
            )

            assert joined.count() == (
                expected * 3
            )

            assert joined.filter(
                F.col("price_vnd_kwh").isNull()
            ).count() == 0

            print(
                f"{profile_name}_REFERENCE_PASS"
            )

        print("\nM02_SPARK_REFERENCE_PASS")

    finally:

        spark.stop()


if __name__ == "__main__":

    main()