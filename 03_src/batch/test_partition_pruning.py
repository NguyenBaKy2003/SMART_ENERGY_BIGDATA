import sys
import time

from pathlib import Path
from pyspark.sql import functions as F

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1])
)

from common.config import get_data_path
from common.spark_session import create_spark


def main():

    spark = create_spark(
        "M04_PARTITION_PRUNING"
    )

    try:

        root = get_data_path("LARGE")

        bronze = spark.read.parquet(
            (root / "bronze" / "reading").as_posix()
        )

        print("===== FULL DATASET =====")

        started = time.perf_counter()

        total_rows = bronze.count()

        full_seconds = time.perf_counter() - started

        print("Total rows:", total_rows)
        print("Duration:", round(full_seconds, 3))

        # Filter one business date.

        daily = bronze.filter(
            F.col("event_date")
            == F.lit("2026-10-01").cast("date")
        )

        print("\n===== PARTITION EXECUTION PLAN =====")

        daily.explain("formatted")

        print("\n===== FILTERED DATASET =====")

        started = time.perf_counter()

        daily_rows = daily.count()

        daily_seconds = time.perf_counter() - started

        print("Daily rows:", daily_rows)
        print("Duration:", round(daily_seconds, 3))

        daily.groupBy("event_date").count().show()

        assert total_rows == 5760000

        assert 0 < daily_rows < total_rows

        assert daily.select(
            "event_date"
        ).distinct().count() == 1

        print("\nM04_PARTITION_QUERY_PASS")

    finally:

        spark.stop()


if __name__ == "__main__":

    main()