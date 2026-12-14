import sys

from pathlib import Path

from pyspark.sql import functions as F


SRC_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(SRC_ROOT))


from common.config import get_data_path

from common.spark_session import create_spark


def main():

    spark = create_spark(
        "M04_EXPLORE_READINGS"
    )

    try:

        root = get_data_path("LARGE")

        path = (
            root / "raw" / "reading.parquet"
        )

        df = spark.read.parquet(
            path.as_posix()
        )

        print("\n===== SPARK INFORMATION =====")

        print("Spark:", spark.version)

        print("Master:", spark.sparkContext.master)

        print(
            "Partitions:",
            df.rdd.getNumPartitions()
        )

        print("\n===== SCHEMA =====")

        df.printSchema()

        print("\n===== SAMPLE =====")

        df.show(10, truncate=False)

        print("\n===== ROW COUNT =====")

        print(df.count())

        print("\n===== STATISTICS =====")

        df.select(

            F.count("*").alias("total_rows"),

            F.countDistinct(
                "event_id"
            ).alias("unique_events"),

            F.countDistinct(
                "meter_id"
            ).alias("meters"),

            F.min(
                "event_time"
            ).alias("start_utc"),

            F.max(
                "event_time"
            ).alias("end_utc")

        ).show(truncate=False)

        print("\n===== PARTITION DISTRIBUTION =====")

        (
            df.withColumn(
                "partition_id",
                F.spark_partition_id()
            )

            .groupBy("partition_id")

            .count()

            .orderBy("partition_id")

            .show(100, truncate=False)
        )

        print("\nM04_05_EXPLORE_PASS")

    finally:

        spark.stop()


if __name__ == "__main__":

    main()