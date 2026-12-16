import hashlib
import json
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

import yaml

from pyspark.errors import StreamingQueryException


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark

from streaming.streaming_benchmark import (
    SCHEMA,
    publish_file,
    make_sink,
    start_stream,
    save_json,
    load_json
)


EVIDENCE = ROOT / "06_tests" / "evidence" / "M18"

CONFIG_FILE = (
    ROOT
    / "02_config"
    / "streaming"
    / "streaming_benchmark.yaml"
)


# =====================================================
# 01. Utilities
# =====================================================

def utc_now():
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def create_case(parent, name):

    root = parent / name

    root.mkdir(
        parents=True,
        exist_ok=False
    )

    paths = {
        "root": root,
        "inbox": root / "inbox",
        "staging": root / "staging",
        "checkpoint": root / "checkpoint",
        "sink": root / "sink"
    }

    for name in [
        "inbox",
        "staging",
        "sink"
    ]:
        paths[name].mkdir()

    return paths


def event(event_id, event_time, ingest_time=None):

    return {
        "event_id": event_id,
        "meter_id": "METER_00001",
        "event_time": event_time,
        "ingest_time": ingest_time or event_time,
        "kwh_total": float(1000 + event_id)
    }


def publish(paths, number, events):

    return publish_file(
        events,
        number,
        paths["inbox"],
        paths["staging"]
    )


def read_sink(paths):

    output = []

    for file in sorted(
        paths["sink"].glob("batch_*.json")
    ):
        output.extend(
            load_json(file)["events"]
        )

    return output


def sink_snapshot(paths):

    return {
        file.name: sha256_file(file)
        for file in sorted(
            paths["sink"].glob("batch_*.json")
        )
    }


def get_watermark(query):

    candidates = []

    for item in query.recentProgress:

        value = item.get(
            "eventTime", {}
        ).get("watermark")

        if value:
            candidates.append(
                datetime.fromisoformat(
                    value.replace("Z", "+00:00")
                )
            )

    return max(candidates) if candidates else None


def summarize_progress(progress):

    batches = {}

    for item in progress:
        batches[item["batchId"]] = item

    consumed = sum(
        int(item.get("numInputRows", 0))
        for item in batches.values()
    )

    dropped = sum(
        int(operator.get(
            "numRowsDroppedByWatermark", 0
        ))
        for item in batches.values()
        for operator in item.get(
            "stateOperators", []
        )
    )

    duplicate_metric_available = any(
        "numDroppedDuplicateRows"
        in operator.get("customMetrics", {})
        for item in batches.values()
        for operator in item.get(
            "stateOperators", []
        )
    )

    duplicate_drops = sum(
        int(
            operator.get(
                "customMetrics", {}
            ).get(
                "numDroppedDuplicateRows", 0
            )
        )
        for item in batches.values()
        for operator in item.get(
            "stateOperators", []
        )
    )

    return {
        "consumed_rows": consumed,
        "watermark_drops": dropped,
        "duplicate_metric_available": (
            duplicate_metric_available
        ),
        "duplicate_drops": duplicate_drops
    }


def finish_case(name, paths, checks, details):

    checks = {
        key: bool(value)
        for key, value in checks.items()
    }

    passed = sum(checks.values())

    result = {
        "test": name,
        "executed_checks": len(checks),
        "passed_checks": passed,
        "failed_checks": len(checks) - passed,
        "checks": checks,
        "details": details,
        "runtime_directory": str(
            paths["root"].relative_to(ROOT)
        ),
        "checked_at_utc": utc_now(),
        "status": (
            "PASS"
            if all(checks.values())
            else "FAIL"
        )
    }

    save_json(
        paths["root"] / "test_manifest.json",
        result
    )

    save_json(
        EVIDENCE / f"{name}.json",
        result
    )

    for key, value in checks.items():

        print(
            f"[{'PASS' if value else 'FAIL'}] "
            f"{name}/{key}",
            flush=True
        )

    if result["status"] != "PASS":
        raise AssertionError(name)

    return result


# =====================================================
# 02. Watermark boundary
# =====================================================

def test_watermark(spark, config, parent):

    paths = create_case(
        parent, "watermark_boundary"
    )

    first = event(
        1,
        "2026-10-01T11:00:00.000Z"
    )

    anchor = event(
        2,
        "2026-10-01T12:00:00.000Z"
    )

    late_accepted = event(
        3,
        "2026-10-01T11:30:00.000Z",
        "2026-10-01T12:05:00.000Z"
    )

    late_dropped = event(
        4,
        "2026-10-01T09:30:00.000Z",
        "2026-10-01T12:05:00.000Z"
    )

    query = start_stream(
        spark,
        config,
        paths["inbox"],
        paths["checkpoint"],
        paths["sink"]
    )

    try:

        # Stage 1: normal data + same-batch duplicate.

        publish(
            paths,
            0,
            [first, first, anchor]
        )

        query.processAllAvailable()

        stage1_output = read_sink(paths)

        stage1_ids = {
            row["event_id"]
            for row in stage1_output
        }

        # Watermark must have advanced before
        # publishing the controlled late events.

        deadline = time.monotonic() + 60

        expected_watermark = datetime(
            2026, 10, 1, 10, 0,
            tzinfo=timezone.utc
        )

        observed_watermark = get_watermark(query)

        while (
            observed_watermark is None
            or observed_watermark < expected_watermark
        ):

            if time.monotonic() > deadline:

                raise RuntimeError(
                    "Watermark did not advance"
                )

            if not query.isActive:
                raise RuntimeError("Query terminated")

            time.sleep(0.5)

            query.processAllAvailable()

            observed_watermark = get_watermark(
                query
            )

        print(
            "[PASS] Watermark advanced:",
            observed_watermark.isoformat()
        )

        # Stage 2: cross-batch duplicate,
        # late accepted and late dropped.

        publish(
            paths,
            1,
            [first, late_accepted, late_dropped]
        )

        query.processAllAvailable()

        progress = list(
            query.recentProgress
        )

    finally:

        if query.isActive:
            query.stop()

    output = read_sink(paths)

    ids = [
        row["event_id"]
        for row in output
    ]

    metrics = summarize_progress(progress)

    save_json(
        paths["root"] / "streaming_progress.json",
        progress
    )

    checks = {
        "STAGE1_EXPECTED_IDS": (
            stage1_ids == {1, 2}
        ),
        "SAME_BATCH_DEDUPLICATION": (
            len(stage1_output) == 2
        ),
        "WATERMARK_ADVANCED": (
            observed_watermark >= expected_watermark
        ),
        "LATE_WITHIN_WATERMARK_ACCEPTED": (
            3 in ids
        ),
        "LATE_OUTSIDE_WATERMARK_DROPPED": (
            4 not in ids
        ),
        "CROSS_BATCH_DEDUPLICATION": (
            ids.count(1) == 1
        ),
        "EXPECTED_OUTPUT_IDS": (
            set(ids) == {1, 2, 3}
            and len(ids) == 3
        ),
        "SOURCE_READ_RECONCILIATION": (
            metrics["consumed_rows"] == 6
        ),
        "WATERMARK_DROP_METRIC": (
            metrics["watermark_drops"] == 1
        ),
        "INPUT_OUTPUT_RECONCILIATION": (
            6 == len(ids) + 2
            + metrics["watermark_drops"]
        )
    }

    if metrics["duplicate_metric_available"]:

        checks["DUPLICATE_DROP_METRIC"] = (
            metrics["duplicate_drops"] == 2
        )

    result = finish_case(

        "watermark_boundary",

        paths,

        checks,

        {
            "input_events": 6,
            "output_events": len(ids),
            "output_ids": sorted(ids),
            "expected_duplicate_drops": 2,
            "watermark": (
                observed_watermark.isoformat()
            ),
            "progress_metrics": metrics
        }

    )

    print("M18_06_WATERMARK_VALIDATION_PASS")

    return result


# =====================================================
# 03. Controlled checkpoint restart
# =====================================================

def test_checkpoint_restart(
    spark,
    config,
    parent
):

    paths = create_case(
        parent,
        "checkpoint_restart"
    )

    first = event(
        101,
        "2026-10-01T11:00:00.000Z"
    )

    repeated = event(
        102,
        "2026-10-01T11:15:00.000Z"
    )

    new_event = event(
        103,
        "2026-10-01T11:30:00.000Z"
    )

    # Run A

    query = start_stream(
        spark,
        config,
        paths["inbox"],
        paths["checkpoint"],
        paths["sink"]
    )

    try:

        publish(
            paths,
            0,
            [first, repeated]
        )

        query.processAllAvailable()

        query_id_a = str(query.id)

        run_id_a = str(query.runId)

        output_a = read_sink(paths)

        snapshot_a = sink_snapshot(paths)

        progress_a = list(
            query.recentProgress
        )

    finally:

        if query.isActive:
            query.stop()

    # Run B: same source, checkpoint and sink.

    query = start_stream(
        spark,
        config,
        paths["inbox"],
        paths["checkpoint"],
        paths["sink"]
    )

    try:

        query_id_b = str(query.id)

        run_id_b = str(query.runId)

        # Restart without any new input first.

        query.processAllAvailable()

        snapshot_no_input = sink_snapshot(
            paths
        )

        output_no_input = read_sink(paths)

        # Replay a known ID and add a new event.

        publish(
            paths,
            1,
            [repeated, new_event]
        )

        query.processAllAvailable()

        progress_b = list(
            query.recentProgress
        )

    finally:

        if query.isActive:
            query.stop()

    output_b = read_sink(paths)

    snapshot_b = sink_snapshot(paths)

    ids_a = [
        row["event_id"]
        for row in output_a
    ]

    ids_no_input = [
        row["event_id"]
        for row in output_no_input
    ]

    ids_b = [
        row["event_id"]
        for row in output_b
    ]

    original_files_preserved = all(
        snapshot_b.get(name) == digest
        for name, digest in snapshot_a.items()
    )

    metrics_a = summarize_progress(
        progress_a
    )

    metrics_b = summarize_progress(
        progress_b
    )

    save_json(
        paths["root"] / "progress_run_a.json",
        progress_a
    )

    save_json(
        paths["root"] / "progress_run_b.json",
        progress_b
    )

    checks = {
        "INITIAL_EVENTS_PROCESSED": (
            sorted(ids_a) == [101, 102]
        ),
        "CHECKPOINT_METADATA_EXISTS": (
            paths["checkpoint"] / "metadata"
        ).is_file(),
        "QUERY_ID_PRESERVED": (
            query_id_a == query_id_b
        ),
        "NEW_RUN_ID": (
            run_id_a != run_id_b
        ),
        "NO_INPUT_RESTART_PRESERVES_SINK": (
            all(
                snapshot_no_input.get(name) == digest
                for name, digest in snapshot_a.items()
            )
            and sorted(ids_no_input) == [101, 102]
        ),
        "OLD_BATCH_FILES_PRESERVED": (
            original_files_preserved
        ),
        "DEDUP_STATE_RECOVERED": (
            ids_b.count(102) == 1
        ),
        "NEW_EVENT_PROCESSED": (
            103 in ids_b
        ),
        "EXPECTED_FINAL_IDS": (
            sorted(ids_b) == [101, 102, 103]
        ),
        "SOURCE_PROGRESS_RECONCILIATION": (
            metrics_a["consumed_rows"]
            + metrics_b["consumed_rows"] == 4
        )
    }

    result = finish_case(

        "checkpoint_restart",

        paths,

        checks,

        {
            "query_id_a": query_id_a,
            "query_id_b": query_id_b,
            "run_id_a": run_id_a,
            "run_id_b": run_id_b,
            "input_events": 4,
            "output_ids": sorted(ids_b),
            "original_sink_files": snapshot_a,
            "final_sink_files": snapshot_b,
            "metrics_a": metrics_a,
            "metrics_b": metrics_b
        }

    )

    print("M18_07_CHECKPOINT_RESTART_PASS")

    return result


# =====================================================
# 04. Fault injection after sink write
# =====================================================

def start_fault_query(
    spark,
    config,
    paths,
    callback
):

    settings = config["spark"]

    stream = spark.readStream.schema(

        SCHEMA

    ).option(

        "maxFilesPerTrigger",
        settings["max_files_per_trigger"]

    ).json(

        paths["inbox"].as_uri()

    )

    stream = stream.withWatermark(

        "event_time",
        settings["watermark"]

    ).dropDuplicatesWithinWatermark([

        "event_id"

    ])

    return stream.writeStream.outputMode(

        "append"

    ).option(

        "checkpointLocation",
        paths["checkpoint"].as_uri()

    ).trigger(

        processingTime=(
            f"{settings['trigger_seconds']} seconds"
        )

    ).foreachBatch(

        callback

    ).start()


def test_fault_recovery(
    spark,
    config,
    parent
):

    paths = create_case(
        parent,
        "fault_recovery"
    )

    injected = {
        "triggered": False,
        "batch_id": None
    }

    marker = "M18_INJECTED_POST_SINK_FAILURE"

    normal_writer = make_sink(
        paths["sink"]
    )

    def failing_writer(batch_df, batch_id):

        normal_writer(
            batch_df,
            batch_id
        )

        target = paths["sink"] / (
            f"batch_{batch_id:010d}.json"
        )

        payload = load_json(target)

        if (
            payload["processed_events"] > 0
            and not injected["triggered"]
        ):

            injected["triggered"] = True

            injected["batch_id"] = int(
                batch_id
            )

            raise RuntimeError(marker)

    query = start_fault_query(

        spark,

        config,

        paths,

        failing_writer

    )

    expected_failure = False

    failure_message = None

    try:

        publish(
            paths,
            0,
            [
                event(
                    201,
                    "2026-10-01T12:00:00.000Z"
                )
            ]
        )

        query.processAllAvailable()

    except StreamingQueryException as exc:

        failure_message = str(exc)

        expected_failure = (
            marker in failure_message
            and injected["triggered"]
        )

        if not expected_failure:
            raise

        print(
            "[PASS] Expected fault was injected"
        )

    finally:

        if query.isActive:
            query.stop()

    if not expected_failure:

        raise AssertionError(
            "Expected streaming failure did not occur"
        )

    batch_id = injected["batch_id"]

    failed_batch_path = paths["sink"] / (
        f"batch_{batch_id:010d}.json"
    )

    if not failed_batch_path.is_file():

        raise AssertionError(
            "Sink output missing after injected fault"
        )

    committed_before = (
        paths["checkpoint"]
        / "commits"
        / str(batch_id)
    ).exists()

    hash_before = sha256_file(
        failed_batch_path
    )

    output_before = read_sink(paths)

    # Restart: same query plan and checkpoint,
    # this time using the original normal sink.

    query = start_stream(

        spark,

        config,

        paths["inbox"],

        paths["checkpoint"],

        paths["sink"]

    )

    try:

        query.processAllAvailable()

        replay_progress = list(
            query.recentProgress
        )

        output_after_replay = read_sink(
            paths
        )

        hash_after_replay = sha256_file(
            failed_batch_path
        )

        committed_after = (
            paths["checkpoint"]
            / "commits"
            / str(batch_id)
        ).exists()

        publish(
            paths,
            1,
            [
                event(
                    202,
                    "2026-10-01T12:30:00.000Z"
                )
            ]
        )

        query.processAllAvailable()

        final_progress = list(
            query.recentProgress
        )

    finally:

        if query.isActive:
            query.stop()

    final_output = read_sink(paths)

    final_ids = sorted(
        row["event_id"]
        for row in final_output
    )

    replay_batch_seen = any(

        int(item["batchId"]) == batch_id

        and int(item.get(
            "numInputRows", 0
        )) > 0

        for item in replay_progress

    )

    checks = {
        "EXPECTED_FAILURE_OBSERVED": (
            expected_failure
        ),
        "SINK_WRITTEN_BEFORE_FAILURE": (
            sorted(
                row["event_id"]
                for row in output_before
            ) == [201]
        ),
        "FAILED_BATCH_NOT_COMMITTED": (
            not committed_before
        ),
        "FAILED_BATCH_REPLAYED": (
            replay_batch_seen
        ),
        "REPLAYED_BATCH_COMMITTED": (
            committed_after
        ),
        "ORIGINAL_SINK_SHA256_PRESERVED": (
            hash_before == hash_after_replay
            == sha256_file(failed_batch_path)
        ),
        "NO_DUPLICATE_AFTER_REPLAY": (
            sorted(
                row["event_id"]
                for row in output_after_replay
            ) == [201]
        ),
        "NEW_EVENT_AFTER_RECOVERY": (
            202 in final_ids
        ),
        "EXPECTED_FINAL_OUTPUT": (
            final_ids == [201, 202]
        )
    }

    save_json(
        paths["root"] / "replay_progress.json",
        replay_progress
    )

    save_json(
        paths["root"] / "final_progress.json",
        final_progress
    )

    result = finish_case(

        "fault_recovery",

        paths,

        checks,

        {
            "injected_failure": marker,
            "failure_message": failure_message,
            "failed_batch_id": batch_id,
            "committed_before_restart": (
                committed_before
            ),
            "committed_after_restart": (
                committed_after
            ),
            "sink_sha256_before": hash_before,
            "sink_sha256_after": hash_after_replay,
            "output_ids": final_ids
        }

    )

    print("M18_07_FAULT_RECOVERY_PASS")

    return result


# =====================================================
# 05. Main reliability test controller
# =====================================================

def main():

    started = time.perf_counter()

    config = yaml.safe_load(

        CONFIG_FILE.read_text(
            encoding="utf-8-sig"
        )

    )["streaming_benchmark"]

    run_id = uuid.uuid4().hex

    runtime = (

        ROOT
        / "04_data"
        / "_stream_benchmark"
        / "reliability"
        / run_id

    )

    runtime.mkdir(
        parents=True,
        exist_ok=False
    )

    spark = create_spark(

        "M18_STREAMING_RELIABILITY",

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
        "spark.sql.adaptive.enabled",
        "false"
    )

    spark.conf.set(
        "spark.sql.streaming.numRecentProgressUpdates",
        "1000"
    )

    tests = []

    error = None

    try:

        for test in [

            test_watermark,

            test_checkpoint_restart,

            test_fault_recovery

        ]:

            tests.append(
                test(
                    spark,
                    config,
                    runtime
                )
            )

    except Exception as exc:

        error = str(exc)

        print("[ERROR]", error)

    finally:

        spark.stop()

    passed = (
        error is None
        and len(tests) == 3
        and all(
            test["status"] == "PASS"
            for test in tests
        )
    )

    summary = {
        "module": "M18.06-M18.07",
        "run_id": run_id,
        "expected_tests": 3,
        "completed_tests": len(tests),
        "executed_checks": sum(
            test["executed_checks"]
            for test in tests
        ),
        "passed_checks": sum(
            test["passed_checks"]
            for test in tests
        ),
        "failed_checks": sum(
            test["failed_checks"]
            for test in tests
        ),
        "tests": tests,
        "runtime_directory": str(
            runtime.relative_to(ROOT)
        ),
        "duration_seconds": round(
            time.perf_counter() - started,
            3
        ),
        "error": error,
        "checked_at_utc": utc_now(),
        "status": "PASS" if passed else "FAIL"
    }

    save_json(
        runtime / "reliability_manifest.json",
        summary
    )

    print(
        json.dumps(
            summary,
            indent=2
        )
    )

    if not passed:

        raise RuntimeError(
            f"Reliability test failed: {error}"
        )

    save_json(
        EVIDENCE / "streaming_reliability.json",
        summary
    )

    print("M18_STREAMING_RELIABILITY_PASS")


if __name__ == "__main__":
    main()