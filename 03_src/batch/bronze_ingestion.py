import argparse
import json
import sys
import time
import uuid

from datetime import datetime, timezone

from pathlib import Path

from pyspark.sql import functions as F


SRC_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(SRC_ROOT))


from common.config import get_data_path

from common.schemas import READING_SCHEMA

from common.spark_session import create_spark


def validate_schema(df):

    actual = {

        field.name: field.dataType

        for field in df.schema.fields

    }

    expected = {

        field.name: field.dataType

        for field in READING_SCHEMA.fields

    }

    if actual != expected:

        raise ValueError(

            f"Invalid schema.\n"

            f"Actual: {actual}\n"

            f"Expected: {expected}"

        )

    print("[PASS] Bronze source schema")


def ingest_bronze(profile_name):

    started = time.perf_counter()

    batch_id = str(uuid.uuid4())

    loaded_at = datetime.now(timezone.utc)

    root = get_data_path(profile_name)

    raw_path = (

        root / "raw" / "reading.parquet"

    )

    bronze_path = (

        root / "bronze" / "reading"

    )

    manifest_path = root / "manifest.json"

    with open(

        manifest_path,

        encoding="utf-8"

    ) as file:

        manifest = json.load(file)

    expected_rows = manifest["raw_rows"]

    spark = create_spark(

        f"M04_BRONZE_{profile_name}"

    )

    try:

        print("=" * 60)

        print("SMART ENERGY - BRONZE INGESTION")

        print("=" * 60)

        print("Profile:", profile_name)

        print("Batch ID:", batch_id)

        print("Source:", raw_path)

        print("Target:", bronze_path)

        raw = spark.read.parquet(

            raw_path.as_posix()

        )

        validate_schema(raw)

        source_rows = raw.count()

        assert source_rows == expected_rows

        print(
            "[PASS] Source rows:",
            source_rows
        )
        bronze = (

            raw

            .withColumn(

                "source_file",

                F.input_file_name()

            )

            .withColumn(

                "bronze_loaded_at",

                F.lit(
                    loaded_at.isoformat()
                ).cast("timestamp")

            )

            .withColumn(

                "batch_id",

                F.lit(batch_id)

            )

            .withColumn(

                "profile_name",

                F.lit(profile_name)

            )

            .withColumn(

                "event_date",

                F.to_date(

                    F.from_utc_timestamp(

                        F.col("event_time"),

                        "Asia/Ho_Chi_Minh"

                    )

                )

            )

        )

        print("\n===== BRONZE SCHEMA =====")

        bronze.printSchema()
        print("\n===== WRITING BRONZE =====")

        (

            bronze

            .repartition(

                16,

                "event_date"

            )

            .write

            .mode("overwrite")

            .partitionBy("event_date")

            .parquet(

                bronze_path.as_posix()

            )

        )

        print("[PASS] Bronze Parquet write")

        restored = spark.read.parquet(

            bronze_path.as_posix()

        )

        print("\n===== BRONZE VALIDATION =====")

        stats = restored.agg(

            F.count("*").alias("rows"),

            F.countDistinct(
                "event_id"
            ).alias("unique_events"),

            F.countDistinct(
                "meter_id"
            ).alias("meters"),

            F.countDistinct(
                "event_date"
            ).alias("days"),

            F.countDistinct(
                "batch_id"
            ).alias("batches")

        ).first()

        target_rows = stats["rows"]

        assert target_rows == source_rows

        assert stats["unique_events"] == (

            manifest["expected_unique_readings"]

        )

        assert stats["meters"] == (

            manifest["meters"]

        )

        assert stats["days"] == (

            manifest["days"]

        )

        assert stats["batches"] == 1

        duplicate_rows = (

            target_rows

            - stats["unique_events"]

        )

        assert duplicate_rows == (

            manifest["anomalies"]["DUPLICATE"]

        )

        print("[PASS] Row reconciliation")

        print("[PASS] Unique event count")

        print("[PASS] Meter count")

        print("[PASS] Date partition count")

        print("[PASS] Batch ID")

        print("[PASS] Duplicate preservation")

        seconds = time.perf_counter() - started

        metadata = {

            "module": "M04",

            "profile": profile_name,

            "batch_id": batch_id,

            "source_rows": source_rows,

            "target_rows": target_rows,

            "unique_events": stats["unique_events"],

            "duplicate_rows": duplicate_rows,

            "meters": stats["meters"],

            "date_partitions": stats["days"],

            "duration_seconds": round(seconds, 3),

            "rows_per_second": round(

                target_rows / max(seconds, 0.001),

                2

            ),

            "status": "PASS"

        }

        metadata_path = (

            root / "bronze" / "manifest.json"

        )

        with open(

            metadata_path,

            "w",

            encoding="utf-8"

        ) as file:

            json.dump(

                metadata,

                file,

                indent=4

            )

        print("\n===== BRONZE SUMMARY =====")

        print(json.dumps(metadata, indent=4))

        print(f"\nM04_{profile_name}_PASS")

    finally:

        spark.stop()
        
if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(

        "--profile",

        choices=["DEV", "TEST", "LARGE"],

        default="DEV"

    )

    args = parser.parse_args()

    ingest_bronze(args.profile)