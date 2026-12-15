from pyspark.sql.types import (

    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    IntegerType,
    TimestampType

)


READING_SCHEMA = StructType([

    StructField(
        "event_id",
        LongType(),
        True
    ),

    StructField(
        "meter_id",
        StringType(),
        True
    ),

    StructField(
        "event_time",
        TimestampType(),
        True
    ),

    StructField(
        "ingest_time",
        TimestampType(),
        True
    ),

    StructField(
        "kwh_total",
        DoubleType(),
        True
    )

])


METER_SCHEMA = StructType([

    StructField("meter_id", StringType(), True),

    StructField("zone_id", StringType(), True),

    StructField("customer_type", StringType(), True),

    StructField("capacity_kw", DoubleType(), True)

])


TARIFF_SCHEMA = StructType([

    StructField("customer_type", StringType(), True),

    StructField("time_band", StringType(), True),

    StructField("price_vnd_kwh", IntegerType(), True)

])


ANOMALY_SCHEMA = StructType([

    StructField("event_id", LongType(), True),

    StructField("meter_id", StringType(), True),

    StructField("start", TimestampType(), True),

    StructField("end", TimestampType(), True),

    StructField("type", StringType(), True)

])

STREAM_READING_SCHEMA = StructType([

    StructField("event_id", LongType(), True),

    StructField("meter_id", StringType(), True),

    StructField("event_time", TimestampType(), True),

    StructField("ingest_time", TimestampType(), True),

    StructField("kwh_total", DoubleType(), True),

    StructField("replay_time", TimestampType(), True)

])