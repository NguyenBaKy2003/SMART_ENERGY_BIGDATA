import os
import sys

from pathlib import Path

from pyspark.sql import SparkSession


def create_spark(
    app_name,
    master="local[4]",
    driver_memory="2g",
    shuffle_partitions=16
):

    # 1. Python environment

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYTHONUTF8"] = "1"

    # 2. Windows Hadoop environment

    if os.name == "nt":

        hadoop_home = Path("C:/hadoop")

        hadoop_bin = hadoop_home / "bin"

        java_home = Path(
            "C:/Program Files/Eclipse Adoptium/"
            "jdk-11.0.32.101-hotspot"
        )

        if not (hadoop_bin / "winutils.exe").exists():

            raise FileNotFoundError(
                "winutils.exe not found"
            )

        if not (hadoop_bin / "hadoop.dll").exists():

            raise FileNotFoundError(
                "hadoop.dll not found"
            )

        if not (java_home / "bin/java.exe").exists():

            raise FileNotFoundError(
                "Java 11 not found"
            )

        os.environ["HADOOP_HOME"] = str(hadoop_home)

        os.environ["JAVA_HOME"] = str(java_home)

        os.environ["PATH"] = os.pathsep.join([

            str(java_home / "bin"),

            str(hadoop_bin),

            os.environ.get("PATH", "")

        ])

    # 3. Spark configuration

    builder = (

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
            "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version",
            "2"
        )

        .config(
            "spark.driver.host",
            "127.0.0.1"
        )

        .config(
            "spark.hadoop.dfs.replication",
            "1"
        )
        .config(
            "spark.hadoop.dfs.client.use.datanode.hostname",
            "true"
        )
        .config(
            "spark.driver.bindAddress",
            "127.0.0.1"
        )

        .config(
            "spark.ui.enabled",
            "true"
        )

    )

    if os.name == "nt":

        builder = builder.config(
            "spark.driver.extraLibraryPath",
            "C:/hadoop/bin"
        )

    spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark