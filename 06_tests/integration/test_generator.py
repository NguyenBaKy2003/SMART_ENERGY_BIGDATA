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
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(
        encoding="utf-8",
        errors="replace"
    )

if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(
        encoding="utf-8",
        errors="replace"
    )
from common.config import (

    get_profile,

    get_data_path,

    expected_readings

)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(

        "--profile",

        choices=["DEV", "TEST", "LARGE"],

        default="DEV"

    )

    args = parser.parse_args()

    profile_name = args.profile

    profile = get_profile(

        profile_name

    )

    root = get_data_path(

        profile_name

    )

    with open(

        root / "manifest.json",

        encoding="utf-8"

    ) as file:

        manifest = json.load(file)

    con = duckdb.connect()

    reading_path = (

        root / "raw" / "reading.parquet"

    ).as_posix()

    truth_path = (

        root / "ground_truth" / "anomaly.parquet"

    ).as_posix()

    con.read_parquet(

        reading_path

    ).create_view("reading")

    con.read_parquet(

        truth_path

    ).create_view("ground_truth")

    total, unique_events, meters = con.sql("""

        SELECT

            COUNT(*),

            COUNT(DISTINCT event_id),

            COUNT(DISTINCT meter_id)

        FROM reading

    """).fetchone()

    invalid = con.sql("""

        SELECT COUNT(*)

        FROM reading

        WHERE

            event_id IS NULL

            OR meter_id IS NULL

            OR event_time IS NULL

            OR ingest_time IS NULL

            OR kwh_total IS NULL

            OR NOT isfinite(kwh_total)

            OR kwh_total < 0

            OR ingest_time < event_time

    """).fetchone()[0]

    expected = expected_readings(

        profile_name

    )

    missing = expected - unique_events

    duplicates = total - unique_events

    anomaly_counts = dict(

        con.sql("""

            SELECT

                type,

                COUNT(*)

            FROM ground_truth

            GROUP BY type

        """).fetchall()

    )

    late_count = con.sql("""

        SELECT COUNT(DISTINCT event_id)

        FROM reading

        WHERE epoch(ingest_time)

              - epoch(event_time) > 60

    """).fetchone()[0]

    checks = [

        (

            "Expected readings",

            expected,

            manifest["expected_readings"]

        ),

        (

            "Raw readings",

            total,

            manifest["raw_rows"]

        ),

        (

            "Unique events",

            unique_events,

            manifest["expected_unique_readings"]

        ),

        (

            "Meter count",

            meters,

            profile["meters"]

        ),

        (

            "Missing events",

            missing,

            manifest["anomalies"]["MISSING"]

        ),

        (

            "Duplicate events",

            duplicates,

            manifest["anomalies"]["DUPLICATE"]

        ),

        (

            "Invalid readings",

            invalid,

            0

        ),

        (

            "Late events",

            late_count,

            manifest["anomalies"]["LATE"]

        )

    ]

    for name, count in anomaly_counts.items():

        checks.append((

            f"Ground truth {name}",

            count,

            manifest["anomalies"][name]

        ))

    passed = 0

    for name, actual, expected_value in checks:

        status = (

            "PASS"

            if actual == expected_value

            else "FAIL"

        )

        print(

            f"[{status}] "

            f"{name:25} "

            f"Actual={actual:,} "

            f"Expected={expected_value:,}"

        )

        if status == "PASS":

            passed += 1

    print("\n===== READING SAMPLE =====")

    con.sql("""

        SELECT *

        FROM reading

        ORDER BY meter_id, event_time

        LIMIT 10

    """).show()

    print("\n===== ANOMALY SUMMARY =====")

    con.sql("""

        SELECT type, COUNT(*) AS total

        FROM ground_truth

        GROUP BY type

        ORDER BY type

    """).show()

    print("\n===== TEST SUMMARY =====")

    print("Tests:", len(checks))

    print("Passed:", passed)

    print("Failed:", len(checks) - passed)

    assert passed == len(checks)

    assert anomaly_counts == manifest["anomalies"]

    print(f"M03_{profile_name}_VALIDATION_PASS")

    con.close()


if __name__ == "__main__":

    main()