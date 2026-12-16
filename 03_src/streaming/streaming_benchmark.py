import argparse
import csv
import hashlib
import json
import math
import os
import sys
import time
import uuid

from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import yaml

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    StringType,
    TimestampType,
    DoubleType
)


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from storage.filesystem import StorageFileSystem


CONFIG_PATH = (
    ROOT
    / "02_config"
    / "streaming"
    / "streaming_benchmark.yaml"
)

SCHEMA = StructType([

    StructField("event_id", LongType(), False),

    StructField("meter_id", StringType(), False),

    StructField("event_time", TimestampType(), False),

    StructField("ingest_time", TimestampType(), False),

    StructField("kwh_total", DoubleType(), False),

    StructField("replay_epoch_ms", LongType(), False)

])


# ==================================================
# 01. Utilities
# ==================================================

def utc_now():

    return datetime.now(timezone.utc).isoformat()


def epoch_ms():

    return time.time_ns() // 1_000_000


def load_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def save_json(path, payload):

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary = path.with_name(
        path.name + ".tmp"
    )

    temporary.write_text(
        json.dumps(
            payload,
            indent=2,
            ensure_ascii=False
        ),
        encoding="utf-8"
    )

    os.replace(temporary, path)


def save_csv(path, rows):

    if not rows:
        return

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with path.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as stream:

        writer = csv.DictWriter(
            stream,
            fieldnames=list(rows[0].keys())
        )

        writer.writeheader()
        writer.writerows(rows)


def percentile(values, probability):

    if not values:
        return None

    ordered = sorted(values)

    position = (
        len(ordered) - 1
    ) * probability

    lower = math.floor(position)

    upper = math.ceil(position)

    if lower == upper:
        return ordered[lower]

    return (
        ordered[lower]
        + (ordered[upper] - ordered[lower])
        * (position - lower)
    )


def fingerprint(rows):

    payload = json.dumps(
        rows,
        sort_keys=True,
        separators=(",", ":")
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()


# ==================================================
# 02. Prepare identical replay inputs
# ==================================================

def prepare_replay(spark, config):

    source = config["source"]

    path = source["path"]

    fs = StorageFileSystem(spark)

    if (
        not fs.exists(path)
        or fs.get_scheme(path) != "hdfs"
    ):

        raise RuntimeError(
            "Invalid HDFS replay source"
        )

    expected_rows = source["requested_events"]

    # Use Spark UTC formatting, avoiding naive Windows
    # datetime conversion in Python.

    raw = spark.read.parquet(path)

    selected = raw.orderBy(

        "ingest_time",

        "event_id",

        "meter_id",

        "event_time",

        "kwh_total"

    ).limit(expected_rows)

    rows = selected.select(

        "event_id",

        "meter_id",

        F.date_format(
            "event_time",
            "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
        ).alias("event_time"),

        F.date_format(
            "ingest_time",
            "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
        ).alias("ingest_time"),

        "kwh_total"

    ).collect()

    events = [
        row.asDict()
        for row in rows
    ]

    if len(events) != expected_rows:

        raise AssertionError(
            "Replay input row count mismatch"
        )

    return events


# ==================================================
# 03. Atomic event publication
# ==================================================

def publish_file(
    events,
    batch_number,
    inbox,
    staging
):

    published_ms = epoch_ms()

    filename = (
        f"events_{batch_number:06d}.json"
    )

    temporary = staging / filename

    target = inbox / filename

    with temporary.open(
        "w",
        encoding="utf-8",
        newline="\n"
    ) as stream:

        for event in events:

            row = dict(event)

            row["replay_epoch_ms"] = (
                published_ms
            )

            stream.write(
                json.dumps(
                    row,
                    ensure_ascii=False
                )
                + "\n"
            )

    if target.exists():

        raise FileExistsError(target)

    # Both folders reside on the same local volume.

    os.replace(temporary, target)

    return {

        "file": filename,

        "events": len(events),

        "replay_epoch_ms": published_ms,

        "visible_epoch_ms": epoch_ms()

    }


# ==================================================
# 04. Atomic, batch-ID-based sink
# ==================================================

def make_sink(sink_dir):

    def write_batch(batch_df, batch_id):

        target = sink_dir / (
            f"batch_{batch_id:010d}.json"
        )

        # Collect is acceptable for this bounded
        # 12,000-event instrumentation experiment.

        collected = batch_df.select(

            "event_id",

            "meter_id",

            "replay_epoch_ms",

            (

                F.col("ingest_time").cast("long")

                - F.col("event_time").cast("long")

            ).alias("source_delay_seconds")

        ).collect()

        rows = sorted(

            [
                row.asDict()
                for row in collected
            ],

            key=lambda row: row["event_id"]

        )

        digest = fingerprint(rows)

        # Replayed micro-batch must have the same
        # event identity and source payload.

        if target.exists():

            previous = load_json(target)

            if previous["payload_sha256"] != digest:

                raise AssertionError(
                    "Replayed batch content mismatch"
                )

            return

        observed_at_ms = epoch_ms()

        output = []

        for row in rows:

            output.append({

                **row,

                "sink_observed_epoch_ms": (
                    observed_at_ms
                ),

                "latency_ms": (
                    observed_at_ms
                    - row["replay_epoch_ms"]
                )

            })

        payload = {

            "batch_id": int(batch_id),

            "processed_events": len(output),

            "payload_sha256": digest,

            "sink_observed_epoch_ms": (
                observed_at_ms
            ),

            "events": output

        }

        save_json(target, payload)

    return write_batch


# ==================================================
# 05. Start streaming query
# ==================================================

def start_stream(
    spark,
    config,
    inbox,
    checkpoint,
    sink
):

    settings = config["spark"]

    source = spark.readStream.schema(

        SCHEMA

    ).option(

        "maxFilesPerTrigger",

        settings["max_files_per_trigger"]

    ).json(

        inbox.as_uri()

    )

    deduplicated = source.withWatermark(

        "event_time",

        settings["watermark"]

    ).dropDuplicatesWithinWatermark([

        "event_id"

    ])

    query = deduplicated.writeStream.outputMode(

        "append"

    ).option(

        "checkpointLocation",

        checkpoint.as_uri()

    ).trigger(

        processingTime=(
            f"{settings['trigger_seconds']} seconds"
        )

    ).foreachBatch(

        make_sink(sink)

    ).start()

    return query


# ==================================================
# 06. Streaming progress metrics
# ==================================================

def read_progress(query):

    # Retain more progress records than the number
    # of expected micro-batches.

    return [
        dict(item)
        for item in query.recentProgress
    ]


def progress_metrics(progress):

    result = []

    for item in progress:

        operators = item.get(
            "stateOperators", []
        )

        result.append({

            "batch_id": int(
                item["batchId"]
            ),

            "timestamp": item.get(
                "timestamp", ""
            ),

            "input_rows": int(
                item.get("numInputRows", 0)
            ),

            "input_rows_per_second": float(
                item.get("inputRowsPerSecond", 0)
            ),

            "processed_rows_per_second": float(
                item.get("processedRowsPerSecond", 0)
            ),

            "trigger_execution_ms": int(

                item.get("durationMs", {}).get(
                    "triggerExecution", 0
                )

            ),

            "watermark": item.get(

                "eventTime", {}

            ).get("watermark", ""),

            "watermark_dropped_rows": sum(

                int(operator.get(
                    "numRowsDroppedByWatermark", 0
                ))

                for operator in operators

            ),

            "state_rows_total": sum(

                int(operator.get(
                    "numRowsTotal", 0
                ))

                for operator in operators

            ),

            "state_memory_bytes": sum(

                int(operator.get(
                    "memoryUsedBytes", 0
                ))

                for operator in operators

            )

        })

    return result


def input_rows_consumed(progress):

    # Use the latest progress for each micro-batch.

    batches = {}

    for item in progress:

        batch_id = item["batchId"]

        batches[batch_id] = max(

            batches.get(batch_id, 0),

            int(item.get("numInputRows", 0))

        )

    return sum(batches.values())


# ==================================================
# 07. Execute one benchmark scenario
# ==================================================

def run_scenario(
    spark,
    config,
    events,
    rate,
    parent_dir
):

    scenario_dir = parent_dir / f"RATE_{rate}"

    scenario_dir.mkdir(
        parents=True,
        exist_ok=False
    )

    inbox = scenario_dir / "inbox"

    staging = scenario_dir / "staging"

    checkpoint = scenario_dir / "checkpoint"

    sink = scenario_dir / "sink"

    evidence = scenario_dir / "evidence"

    for folder in [
        inbox,
        staging,
        sink,
        evidence
    ]:

        folder.mkdir(exist_ok=False)

    print(
        f"\n===== STREAMING RATE {rate} ====="
    )

    expected_ids = {

        event["event_id"]
        for event in events

    }

    query_started = time.perf_counter()

    query = start_stream(

        spark,
        config,
        inbox,
        checkpoint,
        sink

    )

    published = 0

    publications = []

    backlog_samples = []

    progress = []

    error = None

    try:

        # Initialize streaming source before replay.

        query.processAllAvailable()

        startup_seconds = (
            time.perf_counter()
            - query_started
        )

        replay_started = time.perf_counter()

        publication_interval = config[
            "replay"
        ]["publication_interval_seconds"]

        chunk_size = int(
            rate * publication_interval
        )

        for index, offset in enumerate(

            range(0, len(events), chunk_size)

        ):

            if not query.isActive:

                raise RuntimeError(
                    "Streaming query stopped unexpectedly"
                )

            deadline = (

                replay_started
                + index * publication_interval

            )

            remaining = (
                deadline - time.perf_counter()
            )

            if remaining > 0:
                time.sleep(remaining)

            batch = events[
                offset:offset + chunk_size
            ]

            publication = publish_file(

                batch,
                index,
                inbox,
                staging

            )

            publications.append(publication)

            published += len(batch)

            current_progress = read_progress(
                query
            )

            consumed = input_rows_consumed(
                current_progress
            )

            backlog_samples.append({

                "elapsed_seconds": round(

                    time.perf_counter()
                    - replay_started,

                    6

                ),

                "published_events": published,

                "consumed_input_rows": consumed,

                "observed_backlog": max(
                    published - consumed, 0
                )

            })

            if (
                (index + 1) % 10 == 0
                or published == len(events)
            ):

                print(

                    f"[REPLAY] "

                    f"{published:,}/{len(events):,} "

                    f"| backlog="

                    f"{backlog_samples[-1]['observed_backlog']:,}",

                    flush=True

                )

        # Include the final publication interval
        # in the requested replay rate calculation.

        replay_deadline = (

            replay_started
            + len(events) / rate

        )

        remaining = (
            replay_deadline
            - time.perf_counter()
        )

        if remaining > 0:
            time.sleep(remaining)

        replay_seconds = (

            time.perf_counter()
            - replay_started

        )

        # Drain the finite input stream.

        drain_started = time.perf_counter()

        query.processAllAvailable()

        drain_seconds = (

            time.perf_counter()
            - drain_started

        )

        total_seconds = (

            time.perf_counter()
            - replay_started

        )

        progress = read_progress(query)

    except Exception as exc:

        error = str(exc)

        progress = read_progress(query)

    finally:

        query.stop()

    if error is not None:

        save_json(

            evidence / "failed_attempt.json",

            {

                "error": error,

                "published_events": published,

                "status": "FAIL",

                "checked_at_utc": utc_now()

            }

        )

        raise RuntimeError(error)

    # --------------------------------------------------
    # Read sink output.
    # --------------------------------------------------

    output = []

    batch_files = sorted(
        sink.glob("batch_*.json")
    )

    for file in batch_files:

        batch = load_json(file)

        output.extend(batch["events"])

    observed_ids = {

        row["event_id"]
        for row in output

    }

    duplicate_output = (

        len(output) - len(observed_ids)

    )

    missing_ids = (
        expected_ids - observed_ids
    )

    unexpected_ids = (
        observed_ids - expected_ids
    )

    latencies = [

        row["latency_ms"]

        for row in output

    ]

    source_late = sum(

        row["source_delay_seconds"]

        > config["quality"][
            "late_threshold_seconds"
        ]

        for row in output

    )

    progress_rows = progress_metrics(progress)

    consumed = input_rows_consumed(
        progress
    )

    watermark_drops = sum(

        row["watermark_dropped_rows"]

        for row in progress_rows

    )

    backlog_samples.append({

        "elapsed_seconds": round(
            total_seconds, 6
        ),

        "published_events": published,

        "consumed_input_rows": consumed,

        "observed_backlog": max(
            published - consumed, 0
        )

    })

    max_backlog = max(

        row["observed_backlog"]

        for row in backlog_samples

    )

    checks = {

        "PUBLISHED_ALL_EVENTS": (
            published == len(events)
        ),

        "SOURCE_READ_RECONCILIATION": (
            consumed == published
        ),

        "UNIQUE_SINK_IDS": (
            duplicate_output == 0
        ),

        "EXPECTED_EVENT_IDS": (
            not missing_ids
            and not unexpected_ids
        ),

        "NO_WATERMARK_DROP_IN_RATE_TEST": (
            watermark_drops == 0
        ),

        "NONNEGATIVE_EVENT_LATENCY": (
            len(latencies) == len(output)
            and len(output) > 0
            and min(latencies) >= 0
        ),

        "BACKLOG_DRAINED": (
            consumed == published
        ),

        "CHECKPOINT_EXISTS": (
            (checkpoint / "metadata").exists()
            and (checkpoint / "offsets").exists()
            and (checkpoint / "commits").exists()
        )

    }

    passed = all(checks.values())

    summary = {

        "module": "M18",

        "target_rate": rate,

        "input_events": len(events),

        "published_events": published,

        "published_files": len(publications),

        "consumed_input_rows": consumed,

        "expected_unique_events": len(
            expected_ids
        ),

        "expected_duplicate_rows": (
            len(events) - len(expected_ids)
        ),

        "processed_unique_events": len(
            observed_ids
        ),

        "duplicate_sink_rows": duplicate_output,

        "missing_event_ids": len(missing_ids),

        "unexpected_event_ids": len(unexpected_ids),

        "source_late_events": source_late,

        "watermark_dropped_rows": watermark_drops,

        "startup_seconds": startup_seconds,

        "replay_seconds": replay_seconds,

        "drain_seconds": drain_seconds,

        "total_seconds": total_seconds,

        "actual_replay_rate": (
            published / replay_seconds
        ),

        "effective_throughput": (
            len(output) / total_seconds
        ),

        "latency_samples": len(latencies),

        "mean_latency_ms": (
            sum(latencies) / len(latencies)
            if latencies else None
        ),

        "p50_latency_ms": percentile(
            latencies, 0.50
        ),

        "p95_latency_ms": percentile(
            latencies, 0.95
        ),

        "p99_latency_ms": percentile(
            latencies, 0.99
        ),

        "max_latency_ms": (
            max(latencies)
            if latencies else None
        ),

        "max_observed_backlog": max_backlog,

        "final_observed_backlog": max(
            published - consumed, 0
        ),

        "progress_records": len(progress),

        "sink_batch_files": len(batch_files),

        "input_sha256": fingerprint(events),

        "output_event_ids_sha256": fingerprint(
            sorted(observed_ids)
        ),

        "executed_checks": len(checks),

        "passed_checks": sum(
            checks.values()
        ),

        "checks": checks,

        "scenario_directory": str(
            scenario_dir.relative_to(ROOT)
        ),

        "checked_at_utc": utc_now(),

        "status": "PASS" if passed else "FAIL"

    }

    save_json(
        evidence / "streaming_progress.json",
        progress
    )

    save_csv(
        evidence / "microbatch_metrics.csv",
        progress_rows
    )

    save_csv(
        evidence / "publication_metrics.csv",
        publications
    )

    save_csv(
        evidence / "backlog_metrics.csv",
        backlog_samples
    )

    save_csv(
        evidence / "event_latency.csv",
        output
    )

    save_json(
        evidence / "scenario_manifest.json",
        summary
    )

    print(json.dumps(
        summary,
        indent=2
    ))

    if not passed:

        raise AssertionError(
            f"Scenario {rate} acceptance failed"
        )

    print(
        f"M18_RATE_{rate}_BENCHMARK_PASS"
    )

    return summary


# ==================================================
# 08. Main controller
# ==================================================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(

        "--rate",

        choices=["100", "1000", "ALL"],

        default="ALL"

    )

    args = parser.parse_args()

    config = yaml.safe_load(

        CONFIG_PATH.read_text(
            encoding="utf-8-sig"
        )

    )["streaming_benchmark"]

    accepted = load_json(

        ROOT

        / "06_tests"

        / "evidence"

        / "M16"

        / "M16_final_acceptance.json"

    )

    if accepted["status"] != "PASS":

        raise RuntimeError(
            "M16 acceptance is required"
        )

    if config["source"]["path"] != (

        accepted["benchmark_hdfs_root"]

        + "/LARGE/raw/reading.parquet"

    ):

        raise RuntimeError(
            "Unaccepted HDFS source path"
        )

    run_id = uuid.uuid4().hex

    runtime = (

        ROOT

        / config["storage"]["runtime_root"]

        / run_id

    )

    runtime.mkdir(
        parents=True,
        exist_ok=False
    )

    evidence = (

        ROOT

        / config["storage"]["evidence_root"]

    )

    spark_started = time.perf_counter()

    spark = create_spark(

        "M18_ADVANCED_STREAMING_BENCHMARK",

        master=config["spark"]["master"],

        driver_memory=config["spark"][
            "driver_memory"
        ],

        shuffle_partitions=config["spark"][
            "shuffle_partitions"
        ]

    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    spark.conf.set(
        "spark.sql.streaming.numRecentProgressUpdates",
        "1000"
    )

    spark.conf.set(
        "spark.sql.adaptive.enabled",
        "false"
    )

    initialization_seconds = (

        time.perf_counter()
        - spark_started

    )

    scenarios = []

    try:

        prepare_started = time.perf_counter()

        events = prepare_replay(
            spark,
            config
        )

        preparation_seconds = (

            time.perf_counter()
            - prepare_started

        )

        save_json(

            runtime / "replay_input.json",

            events

        )

        rates = (

            config["replay"]["rates"]

            if args.rate == "ALL"

            else [int(args.rate)]

        )

        for rate in rates:

            scenario = run_scenario(

                spark,

                config,

                events,

                rate,

                runtime

            )

            scenarios.append(scenario)

    finally:

        spark.stop()

    input_equal = (

        len({

            item["input_sha256"]

            for item in scenarios

        }) == 1

    )

    output_equal = (

        len({

            item["output_event_ids_sha256"]

            for item in scenarios

        }) == 1

    )

    summary = {

        "module": "M18.02-M18.05",

        "run_id": run_id,

        "scope": args.rate,

        "source_storage": "HDFS",

        "streaming_storage": "LOCAL",

        "source_path": config["source"]["path"],

        "input_events_per_scenario": len(events),

        "initialization_seconds": (
            initialization_seconds
        ),

        "preparation_seconds": (
            preparation_seconds
        ),

        "scenarios": scenarios,

        "identical_replay_input": input_equal,

        "identical_output_event_ids": output_equal,

        "limitations": [

            "File-based streaming, not Kafka",

            "Bounded 12000-event scenarios",

            "Local single-machine Spark",

            "Backlog sampled at publication boundaries",

            "Latency measured before atomic sink commit",

            "Replay rates executed once each",

            "Sink instrumentation collects bounded batches"

        ],

        "checked_at_utc": utc_now(),

        "status": (

            "PASS"

            if input_equal
            and output_equal
            and all(
                item["status"] == "PASS"
                for item in scenarios
            )

            else "FAIL"

        )

    }

    save_json(

        runtime / "streaming_benchmark_manifest.json",

        summary

    )

    if summary["status"] != "PASS":

        raise AssertionError(
            "Streaming scenario comparison failed"
        )

    save_json(

        evidence /

        f"streaming_benchmark_{args.rate}.json",

        summary

    )

    save_csv(

        evidence /

        f"streaming_benchmark_{args.rate}_summary.csv",

        [

            {

                key: value

                for key, value in item.items()

                if key != "checks"

            }

            for item in scenarios

        ]

    )

    print("\n===== STREAMING BENCHMARK SUMMARY =====")

    for item in scenarios:

        print(

            f"Rate={item['target_rate']} | "

            f"Actual={item['actual_replay_rate']:.2f}/s | "

            f"P95={item['p95_latency_ms']:.2f}ms | "

            f"Max backlog="

            f"{item['max_observed_backlog']} | "

            f"Status={item['status']}"

        )

    print(

        f"M18_STREAMING_BENCHMARK_"

        f"{args.rate}_PASS"

    )


if __name__ == "__main__":

    main()