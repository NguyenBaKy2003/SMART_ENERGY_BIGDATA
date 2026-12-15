import sys
import uuid

from pathlib import Path

from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(ROOT / "03_src")
)

from common.spark_session import create_spark


def main():

    spark = create_spark(
        "M04_HADOOP_NATIVE_TEST",
        master="local[2]"
    )

    try:

        jvm = spark._jvm

        hadoop_config = (
            spark.sparkContext
            ._jsc.hadoopConfiguration()
        )

        print("=" * 60)
        print("HADOOP NATIVE ENVIRONMENT TEST")
        print("=" * 60)

        print(
            "Spark:",
            spark.version
        )

        print(
            "Java version:",
            jvm.java.lang.System.getProperty(
                "java.version"
            )
        )

        print(
            "Java home:",
            jvm.java.lang.System.getProperty(
                "java.home"
            )
        )

        print(
            "Java architecture:",
            jvm.java.lang.System.getProperty(
                "os.arch"
            )
        )

        print(
            "Java library path:",
            jvm.java.lang.System.getProperty(
                "java.library.path"
            )
        )

        print(
            "Hadoop:",
            jvm.org.apache.hadoop.util
            .VersionInfo.getVersion()
        )

        print(
            "Native loaded:",
            jvm.org.apache.hadoop.util
            .NativeCodeLoader.isNativeCodeLoaded()
        )

        committer = hadoop_config.get(
            "mapreduce.fileoutputcommitter.algorithm.version"
        )

        print("Committer:", committer)

        assert committer == "2"

        print("[PASS] Committer configuration")

        # T01 - Spark DataFrame

        df = spark.range(10000)

        assert df.count() == 10000

        print("[PASS] T01 - DataFrame")

        # Use a new directory for each test.

        output = (
            ROOT
            / "06_tests"
            / "evidence"
            / f"parquet_test_{uuid.uuid4().hex[:8]}"
        )

        # T02 - Partitioned Parquet write

        df = df.withColumn(
            "group_id",
            F.col("id") % 4
        )

        (
            df.repartition(4, "group_id")

            .write

            .mode("errorifexists")

            .partitionBy("group_id")

            .parquet(output.as_posix())
        )

        print("[PASS] T02 - Parquet write")

        # T03 - Parquet read

        restored = spark.read.parquet(
            output.as_posix()
        )

        assert restored.count() == 10000

        print("[PASS] T03 - Parquet read")

        # T04 - Partition validation

        assert (
            restored.select("group_id")
            .distinct()
            .count()
        ) == 4

        print("[PASS] T04 - Partition validation")

        # T05 - Data reconciliation

        assert restored.agg(
            F.sum("id")
        ).first()[0] == 49995000

        print("[PASS] T05 - Data reconciliation")

        print("\n===== TEST SUMMARY =====")
        print("Tests: 5")
        print("Passed: 5")
        print("Failed: 0")

        print("Output:", output)

        print("\nM04_PARQUET_IO_PASS")

    finally:

        spark.stop()


if __name__ == "__main__":

    main()