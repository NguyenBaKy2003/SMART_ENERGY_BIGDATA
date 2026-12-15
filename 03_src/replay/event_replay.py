import argparse
import json
import os
import sys
import time

from datetime import datetime, timezone
from pathlib import Path

import duckdb


sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1])
)

from common.config import get_data_path
def publish_json(rows, staging, inbox, sequence):

    filename = f"events_{sequence:08d}.json"

    temporary_file = staging / filename

    target_file = inbox / filename

    if target_file.exists():
        raise FileExistsError(target_file)

    with open(
        temporary_file,
        "w",
        encoding="utf-8"
    ) as file:

        for row in rows:

            event_id, meter_id, event_time, ingest_time, kwh = row

            event = {

                "event_id": int(event_id),

                "meter_id": meter_id,

                "event_time": event_time.isoformat(),

                "ingest_time": ingest_time.isoformat(),

                "kwh_total": float(kwh),

                "replay_time": datetime.now(
                    timezone.utc
                ).isoformat()

            }

            file.write(
                json.dumps(event) + "\n"
            )

    os.replace(
        temporary_file,
        target_file
    )
def replay(profile, rate, limit, run_id):

    if rate <= 0 or limit <= 0:
        raise ValueError("Rate and limit must be positive")

    root = get_data_path(profile)

    raw_path = root / "raw" / "reading.parquet"

    stream_root = root / "streaming" / run_id

    inbox = stream_root / "inbox"

    staging = stream_root / "staging"

    stream_root.mkdir(
        parents=True,
        exist_ok=True
    )

    inbox.mkdir(exist_ok=True)
    staging.mkdir(exist_ok=True)

    if any(inbox.iterdir()) or (
        stream_root / "replay_manifest.json"
    ).exists():
        raise RuntimeError(
            "Use a new run-id for each replay"
        )

    con = duckdb.connect()

    con.execute("SET TimeZone = 'UTC'")

    try:

        relation = con.read_parquet(
            raw_path.as_posix()
        )

        relation.create_view("reading")

        cursor = con.execute(

            """
            SELECT
                event_id,
                meter_id,
                event_time,
                ingest_time,
                kwh_total
            FROM reading
            ORDER BY ingest_time, event_id
            LIMIT ?
            """,

            [limit]

        )

        sequence = 0
        emitted = 0

        batch_size = max(1, rate)

        started = time.perf_counter()

        print("=" * 60)
        print("SMART ENERGY EVENT REPLAY")
        print("=" * 60)

        print("Profile:", profile)
        print("Run ID:", run_id)
        print("Target rate:", rate)
        print("Requested events:", limit)

        while True:

            rows = cursor.fetchmany(batch_size)

            if not rows:
                break

            sequence += 1

            publish_json(
                rows,
                staging,
                inbox,
                sequence
            )

            emitted += len(rows)

            # Rate limiting.

            target_seconds = emitted / rate

            elapsed = time.perf_counter() - started

            sleep_seconds = target_seconds - elapsed

            if sleep_seconds > 0:

                time.sleep(sleep_seconds)

            elapsed = time.perf_counter() - started

            if sequence % 5 == 0:

                print(

                    f"Published={emitted:,} "

                    f"Files={sequence} "

                    f"Rate={emitted / elapsed:,.2f}/s",

                    flush=True
                )

        elapsed = time.perf_counter() - started

        actual_rate = emitted / max(elapsed, 0.001)

        status = (

            "PASS"

            if emitted == limit and actual_rate >= 100

            else "FAIL"

        )

        manifest = {

            "module": "M10",

            "profile": profile,

            "run_id": run_id,

            "target_events_per_second": rate,

            "requested_events": limit,

            "published_events": emitted,

            "published_files": sequence,

            "duration_seconds": round(elapsed, 3),

            "actual_events_per_second": round(
                actual_rate, 2
            ),

            "status": status

        }

        manifest_path = (
            stream_root / "replay_manifest.json"
        )

        manifest_path.write_text(

            json.dumps(manifest, indent=4),

            encoding="utf-8"

        )

        print(json.dumps(manifest, indent=4))

        if status != "PASS":
            raise RuntimeError("Replay acceptance failed")

        print("M10_REPLAY_PASS")

    finally:

        con.close()
if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        choices=["DEV", "TEST", "LARGE"],
        default="LARGE"
    )

    parser.add_argument(
        "--rate",
        type=int,
        default=1000
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=100000
    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    args = parser.parse_args()

    if not args.run_id.replace("_", "").isalnum():

        parser.error(
            "run-id must contain letters, numbers or underscores"
        )

    replay(
        args.profile,
        args.rate,
        args.limit,
        args.run_id
    )