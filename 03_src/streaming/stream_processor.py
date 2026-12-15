import argparse
import json
import os
import sys
import time

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1])
)

from common.config import get_data_path

from common.schemas import (
    STREAM_READING_SCHEMA,
    METER_SCHEMA
)

from common.spark_session import create_spark

from batch.quality_rules import (
    validate_readings,
    validate_meter
)
def write_json_atomic(path, data):

    temporary = path.with_suffix(".tmp")

    with open(

        temporary,

        "w",

        encoding="utf-8"

    ) as file:

        json.dump(
            data,
            file,
            indent=4
        )

    os.replace(
        temporary,
        path
    )
def make_batch_handler(metrics_path):

    def process_batch(batch_df, batch_id):

        started = time.perf_counter()

        stats = batch_df.agg(

            F.count("*").alias(
                "processed_events"
            ),

            F.countDistinct("meter_id").alias(
                "active_meters"
            ),

            F.sum(

                F.when(

                    (
                        F.col("ingest_time").cast("double")
                        - F.col("event_time").cast("double")
                    ) > 60,

                    1

                ).otherwise(0)

            ).alias("late_events"),

            F.max("event_time").alias(
                "max_event_time"
            ),

            F.avg(

                F.current_timestamp().cast("double")

                - F.col("replay_time").cast("double")

            ).alias("mean_replay_latency_seconds")

        ).first().asDict()

        processed = stats["processed_events"]

        if processed == 0:
            return

        max_event_time = stats["max_event_time"]

        duration = time.perf_counter() - started

        metadata = {

            "batch_id": int(batch_id),

            "processed_events": processed,

            "active_meters": stats["active_meters"],

            "late_events": stats["late_events"] or 0,

            "max_event_time_utc": (

                max_event_time.isoformat() + "Z"

                if max_event_time

                else None

            ),

            "mean_replay_latency_seconds": round(

                stats["mean_replay_latency_seconds"] or 0,

                3

            ),

            "processing_seconds": round(duration, 3),

            "metrics_rows_per_second": round(

                processed / max(duration, 0.001),

                2

            ),

            "processed_at": datetime.now(
                timezone.utc
            ).isoformat()

        }

        path = metrics_path / (
            f"batch_{batch_id:08d}.json"
        )

        write_json_atomic(
            path,
            metadata
        )

        print(
            json.dumps(metadata),
            flush=True
        )

    return process_batch

def run_stream(profile, run_id, available_now=False):

    root = get_data_path(profile)

    stream_root = root / "streaming" / run_id

    inbox = stream_root / "inbox"

    metrics_path = stream_root / "metrics"

    checkpoint = stream_root / "checkpoints"

    for directory in [

        inbox,
        metrics_path,
        checkpoint

    ]:

        directory.mkdir(
            parents=True,
            exist_ok=True
        )

    spark = create_spark(

        f"M11_STREAM_{profile}",

        master="local[4]",

        shuffle_partitions=4

    )

    query = None

    try:

        meters = (

            spark.read

            .option("header", True)

            .schema(METER_SCHEMA)

            .csv(

                (
                    root / "reference" / "meter.csv"
                ).as_posix()

            )

        )

        # 1. Define streaming source.

        source = (

            spark.readStream

            .schema(STREAM_READING_SCHEMA)

            .option("maxFilesPerTrigger", 20)

            .json(inbox.as_posix())

        )

        # 2. Reuse Data Quality rules.

        validated = validate_readings(source)

        validated = validate_meter(
            validated,
            meters
        )

        valid = validated.filter(

            F.col("reject_reason").isNull()

            & F.col("replay_time").isNotNull()

        ).drop("reject_reason")

        # 3. Stateful deduplication.

        unique = (

            valid.withWatermark(
                "event_time",
                "2 hours"
            )

            .dropDuplicatesWithinWatermark(
                ["event_id"]
            )

        )

        # 4. Streaming sink.

        writer = (

            unique.writeStream

            .queryName(
                f"energy_{profile}_{run_id}"
            )

            .outputMode("append")

            .option(

                "checkpointLocation",

                checkpoint.as_posix()

            )

            .foreachBatch(

                make_batch_handler(
                    metrics_path
                )

            )

        )

        if available_now:

            writer = writer.trigger(
                availableNow=True
            )

        else:

            writer = writer.trigger(
                processingTime="5 seconds"
            )

        query = writer.start()

        print("=" * 60)
        print("SMART ENERGY STRUCTURED STREAMING")
        print("=" * 60)

        print("Profile:", profile)
        print("Run ID:", run_id)
        print("Inbox:", inbox)
        print("Checkpoint:", checkpoint)

        print("M11_STREAM_STARTED", flush=True)

        query.awaitTermination()

        if available_now:
            print("M11_AVAILABLE_NOW_COMPLETE")

    except KeyboardInterrupt:

        print("Streaming stop requested")

    finally:

        if query is not None and query.isActive:
            query.stop()

        spark.stop()

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(

        "--profile",

        choices=["DEV", "TEST", "LARGE"],

        default="LARGE"

    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    parser.add_argument(
        "--available-now",
        action="store_true"
    )

    args = parser.parse_args()

    if not args.run_id.replace("_", "").isalnum():

        parser.error("Invalid run-id")

    run_stream(

        args.profile,

        args.run_id,

        args.available_now

    )