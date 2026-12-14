import os
import sys

from pyspark.sql import SparkSession


def create_spark(
    app_name,
    master="local[4]",
    driver_memory="2g",
    shuffle_partitions=16
):

    os.environ["PYSPARK_PYTHON"] = sys.executable

    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

    spark = (
        SparkSession.builder

        .appName(app_name)

        .master(master)

        .config(
            "spark.driver.memory",
            driver_memory
        )

        .config(
            "spark.sql.shuffle.partitions",
            str(shuffle_partitions)
        )

        .config(
            "spark.sql.session.timeZone",
            "UTC"
        )

        .config(
            "spark.sql.adaptive.enabled",
            "true"
        )

        .config(
            "spark.sql.parquet.compression.codec",
            "snappy"
        )

        .config(
            "spark.driver.host",
            "127.0.0.1"
        )

        .config(
            "spark.driver.bindAddress",
            "127.0.0.1"
        )

        .config(
            "spark.ui.enabled",
            "true"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark