import sys
from pathlib import Path

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1])
)

from common.config import get_data_path
from common.spark_session import create_spark


spark = create_spark(
    "M06_CONSUMPTION_ANALYTICS"
)

try:

    root = get_data_path("LARGE")

    df = spark.read.parquet(

        (
            root / "silver" / "consumption"
        ).as_posix()

    )

    df.createOrReplaceTempView(
        "consumption"
    )

    print("\n===== CONSUMPTION BY CUSTOMER =====")

    spark.sql("""

        SELECT

            customer_type,

            COUNT(DISTINCT meter_id) AS meters,

            ROUND(
                SUM(consumption_kwh), 2
            ) AS total_kwh,

            ROUND(
                MAX(average_kw), 2
            ) AS max_meter_kw

        FROM consumption

        GROUP BY customer_type

        ORDER BY total_kwh DESC

    """).show(truncate=False)

    print("\n===== CONSUMPTION BY ZONE =====")

    spark.sql("""

        SELECT

            zone_id,

            ROUND(
                SUM(consumption_kwh), 2
            ) AS total_kwh

        FROM consumption

        GROUP BY zone_id

        ORDER BY total_kwh DESC

    """).show(truncate=False)

    print("\n===== CAPACITY ALERTS =====")

    spark.sql("""

        SELECT

            meter_id,

            zone_id,

            customer_type,

            event_time,

            ROUND(average_kw, 2) AS average_kw,

            capacity_kw,

            ROUND(
                average_kw / capacity_kw,
                2
            ) AS capacity_ratio

        FROM consumption

        WHERE capacity_alert = TRUE

        ORDER BY capacity_ratio DESC

        LIMIT 20

    """).show(truncate=False)

    print("\nM06_ANALYTICS_PASS")

finally:

    spark.stop()