from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = (
        SparkSession.builder
        .appName("M01_03_SPARK_TEST")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("=" * 55)
        print("SMART ENERGY BIG DATA - SPARK TEST")
        print("=" * 55)

        print("Spark Version:", spark.version)
        print("Spark Master:", spark.sparkContext.master)

        df = spark.range(100000)

        count = df.count()

        total = df.agg(
            F.sum("id").alias("total")
        ).first()["total"]

        print("Row Count:", count)
        print("Sum:", total)

        assert count == 100000
        assert total == 4999950000

        spark.sql("""
            SELECT
                1 AS id,
                'SMART_ENERGY' AS project
        """).show()

        print("M01_03_SPARK_PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
