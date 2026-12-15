import argparse
import json
import sys

from pathlib import Path

import duckdb


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(ROOT / "03_src")
)

from common.config import get_data_path


def validate_stream(profile, run_id):

    root = get_data_path(profile)

    stream_root = root / "streaming" / run_id

    replay = json.loads(

        (
            stream_root / "replay_manifest.json"
        ).read_text(encoding="utf-8")

    )

    files = sorted(

        (stream_root / "metrics").glob(
            "batch_*.json"
        )

    )

    batches = [

        json.loads(
            path.read_text(encoding="utf-8")
        )

        for path in files

    ]

    assert batches, "No streaming metrics"

    processed = sum(

        batch["processed_events"]

        for batch in batches

    )

    late_events = sum(

        batch["late_events"]

        for batch in batches

    )

    weighted_latency = sum(

        batch["mean_replay_latency_seconds"]
        * batch["processed_events"]

        for batch in batches

    ) / max(processed, 1)

    con = duckdb.connect()

    try:

        path = (

            stream_root / "inbox" / "*.json"

        ).as_posix()

        con.read_json(path).create_view(
            "events"
        )

        raw_rows, unique_events = con.sql("""

            SELECT
                COUNT(*),
                COUNT(DISTINCT event_id)
            FROM events

        """).fetchone()

    finally:

        con.close()

    expected_duplicate_rows = (
        raw_rows - unique_events
    )

    checks = {

        "replay_status":

            replay["status"] == "PASS",

        "minimum_replay_rate":

            replay["actual_events_per_second"] >= 100,

        "file_reconciliation":

            raw_rows == replay["published_events"],

        "unique_event_reconciliation":

            processed == unique_events,

        "unique_batch_ids":

            len({b["batch_id"] for b in batches})
            == len(batches),

        "checkpoint_exists":

            (stream_root / "checkpoints").exists()

    }

    for name, passed in checks.items():

        print(
            f"[{'PASS' if passed else 'FAIL'}] {name}"
        )

    metadata = {

        "module": "M11",

        "profile": profile,

        "run_id": run_id,

        "published_events": raw_rows,

        "expected_unique_events": unique_events,

        "processed_unique_events": processed,

        "expected_duplicate_rows": expected_duplicate_rows,

        "streaming_batches": len(batches),

        "late_events": late_events,

        "mean_replay_latency_seconds": round(
            weighted_latency, 3
        ),

        "replay_events_per_second": replay[
            "actual_events_per_second"
        ],

        "tests": checks,

        "status": (
            "PASS" if all(checks.values()) else "FAIL"
        )

    }

    (
        stream_root / "streaming_manifest.json"
    ).write_text(

        json.dumps(metadata, indent=4),

        encoding="utf-8"

    )

    print(json.dumps(metadata, indent=4))

    assert all(checks.values())

    print("M11_STREAMING_PASS")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        default="LARGE"
    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    args = parser.parse_args()

    validate_stream(
        args.profile,
        args.run_id
    )