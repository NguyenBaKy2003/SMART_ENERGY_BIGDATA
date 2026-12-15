import sys

from pathlib import Path

from pyspark.sql import functions as F


sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1])
)

from common.config import get_data_path

from common.spark_session import create_spark


spark = create_spark(
    "M04_EXECUTION_PLAN"
)

try:

    root = get_data_path("LARGE")

    df = spark.read.parquet(

        (
            root / "raw" / "reading.parquet"
        ).as_posix()
    )

    result = (

        df.filter(
            F.col("kwh_total") >= 0
        )

        .groupBy("meter_id")

        .agg(
            F.count("*").alias("reading_count")
        )

    )

    print("\n===== EXECUTION PLAN =====")

    result.explain("formatted")

    print("\n===== QUERY RESULT =====")

    result.show(10)

    print("\nM04_06_EXECUTION_PLAN_PASS")

finally:
    input("Press Enter to stop Spark...")
    spark.stop()
