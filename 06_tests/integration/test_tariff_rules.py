import sys
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from batch.tariff_rules import calculate_cost


spark = create_spark(
    "M08_TARIFF_TEST",
    master="local[2]"
)

try:

    rows = [

        (1, "RESIDENTIAL",
         "2026-10-01 08:30:00",
         "2026-10-01 09:00:00",
         10.0, "VALID"),

        (2, "RESIDENTIAL",
         "2026-10-01 09:00:00",
         "2026-10-01 09:30:00",
         10.0, "VALID"),

        (3, "RESIDENTIAL",
         "2026-10-01 08:45:00",
         "2026-10-01 09:15:00",
         10.0, "VALID"),

        (4, "RESIDENTIAL",
         "2026-10-01 01:00:00",
         "2026-10-01 01:30:00",
         10.0, "VALID"),

        (5, "RESIDENTIAL",
         "2026-10-01 10:00:00",
         "2026-10-01 11:00:00",
         None, "GAP"),

        (6, "RESIDENTIAL",
         "2026-10-01 23:30:00",
         "2026-10-02 00:00:00",
         10.0, "VALID")

    ]

    df = spark.createDataFrame(

        rows,

        [
            "event_id",
            "customer_type",
            "previous_time",
            "event_time",
            "consumption_kwh",
            "quality_status"
        ]

    )

    # Test inputs are local Vietnam time.
    # Convert them to UTC before processing.

    for column in [
        "previous_time",
        "event_time"
    ]:

        df = df.withColumn(

            column,

            F.to_utc_timestamp(

                F.to_timestamp(column),

                "Asia/Ho_Chi_Minh"

            )

        )

    tariffs = spark.createDataFrame(

        [
            ("RESIDENTIAL", "OFF_PEAK", 1800),
            ("RESIDENTIAL", "NORMAL", 2500),
            ("RESIDENTIAL", "PEAK", 3500)
        ],

        [
            "customer_type",
            "time_band",
            "price_vnd_kwh"
        ]

    )

    result = calculate_cost(df, tariffs)

    result.select(

        "event_id",
        "time_band",
        "cost_status",
        "consumption_kwh",
        "estimated_cost_vnd",
        "tariff_date"

    ).orderBy("event_id").show(truncate=False)

    actual = {

        row["event_id"]: row.asDict()

        for row in result.collect()

    }

    assert len(actual) == 6

    assert actual[1]["time_band"] == "NORMAL"
    assert actual[1]["estimated_cost_vnd"] == 25000

    assert actual[2]["time_band"] == "PEAK"
    assert actual[2]["estimated_cost_vnd"] == 35000

    assert actual[3]["cost_status"] == "CROSS_BAND"
    assert actual[3]["estimated_cost_vnd"] is None

    assert actual[4]["estimated_cost_vnd"] == 18000

    assert actual[5]["estimated_cost_vnd"] is None

    assert actual[6]["estimated_cost_vnd"] == 18000

    assert str(actual[6]["tariff_date"]) == "2026-10-01"

    print("M08_TARIFF_RULES_PASS")

finally:

    spark.stop()