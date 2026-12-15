import argparse
import json
import sys
import time

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


SRC_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(SRC_ROOT))


from common.config import (

    load_config,

    get_profile,

    get_data_path

)

from generator.time_series import (

    build_time_index,

    build_time_features

)

from generator.load_profile import generate_power

from generator.energy_engine import (

    power_to_energy,

    apply_meter_resets

)

from generator.anomaly_engine import (

    ANOMALY_CODES,

    build_anomaly_plan

)


READING_SCHEMA = pa.schema([

    ("event_id", pa.int64()),

    ("meter_id", pa.string()),

    ("event_time", pa.timestamp("us", tz="UTC")),

    ("ingest_time", pa.timestamp("us", tz="UTC")),

    ("kwh_total", pa.float64())

])


ANOMALY_SCHEMA = pa.schema([

    ("event_id", pa.int64()),

    ("meter_id", pa.string()),

    ("start", pa.timestamp("us", tz="UTC")),

    ("end", pa.timestamp("us", tz="UTC")),

    ("type", pa.string())

])


CODE_TO_NAME = {

    value: key

    for key, value in ANOMALY_CODES.items()

}
def generate_meter_readings(

    meter,

    features,

    labels,

    meter_index,

    interval_minutes,

    hot_days,

    rng

):

    sample_count = len(features)

    power = generate_power(

        customer_type=meter.customer_type,

        capacity_kw=meter.capacity_kw,

        features=features,

        hot_days=hot_days,

        rng=rng

    )

    energy = power_to_energy(

        power,

        interval_minutes

    )

    # The first reading is a baseline.

    energy[0] = 0

    spike_mask = (

        labels == ANOMALY_CODES["SPIKE"]

    )

    # Create a consumption spike above capacity.

    energy[spike_mask] = (

        meter.capacity_kw

        * rng.uniform(

            1.5,

            3.0,

            size=int(spike_mask.sum())

        )

        * interval_minutes / 60.0

    )

    reset_positions = np.flatnonzero(

        labels == ANOMALY_CODES["RESET"]

    )

    initial_kwh = rng.uniform(

        100,

        10000

    )

    totals = apply_meter_resets(

        energy,

        reset_positions,

        initial_kwh

    )

    event_ids = (

        meter_index * sample_count

        + np.arange(sample_count)

        + 1

    )

    event_times = pd.DatetimeIndex(

        features["event_time"]

    )

    delays = rng.integers(

        1,

        11,

        size=sample_count

    )

    late_mask = (

        labels == ANOMALY_CODES["LATE"]

    )

    delays[late_mask] = rng.integers(

        120,

        3601,

        size=int(late_mask.sum())

    )

    ingest_times = (

        event_times

        + pd.to_timedelta(

            delays,

            unit="s"

        )

    )

    readings = pd.DataFrame({

        "event_id": event_ids,

        "meter_id": meter.meter_id,

        "event_time": event_times,

        "ingest_time": ingest_times,

        "kwh_total": totals.round(6)

    })

    anomaly_mask = labels != 0

    truth = pd.DataFrame({

        "event_id": event_ids[anomaly_mask],

        "meter_id": meter.meter_id,

        "start": event_times[anomaly_mask],

        "end": (

            event_times[anomaly_mask]

            + pd.Timedelta(

                minutes=interval_minutes

            )

        ),

        "type": [

            CODE_TO_NAME[int(code)]

            for code in labels[anomaly_mask]

        ]

    })

    missing_mask = (

        labels == ANOMALY_CODES["MISSING"]

    )

    duplicate_mask = (

        labels == ANOMALY_CODES["DUPLICATE"]

    )

    duplicates = readings.loc[

        duplicate_mask

    ].copy()

    readings = readings.loc[

        ~missing_mask

    ]

    readings = pd.concat(

        [readings, duplicates],

        ignore_index=True

    )

    return readings, truth

# Xây dựng Parquet Writer
def generate(profile_name):

    started = time.perf_counter()

    config = load_config()

    profile = get_profile(
        profile_name
    )

    root = get_data_path(
        profile_name
    )

    meter_path = (

        root

        / "reference"

        / "meter.csv"

    )

    meters = pd.read_csv(meter_path)

    meter_count = len(meters)

    assert meter_count == profile["meters"]

    assert meters["meter_id"].is_unique

    interval = profile["interval_minutes"]

    days = profile["days"]

    rng = np.random.default_rng(

        config["project"]["random_seed"]

    )

    timestamps = build_time_index(

        config["simulation"]["start_date"],

        days,

        interval

    )

    features = build_time_features(

        timestamps

    )

    samples_per_meter = len(features)

    expected = (

        meter_count

        * samples_per_meter

    )

    labels, anomaly_summary = (

        build_anomaly_plan(

            meter_count,

            samples_per_meter,

            config["data_quality"],

            rng

        )

    )

    hot_days = rng.choice(

        days,

        size=max(1, int(days * 0.15)),

        replace=False

    )

    raw_dir = root / "raw"

    truth_dir = root / "ground_truth"

    raw_dir.mkdir(

        parents=True,

        exist_ok=True

    )

    truth_dir.mkdir(

        parents=True,

        exist_ok=True

    )

    reading_path = (

        raw_dir / "reading.parquet"

    )

    truth_path = (

        truth_dir / "anomaly.parquet"

    )

    raw_rows = 0

    truth_rows = 0

    reading_batches = []

    truth_batches = []

    print("=" * 60)

    print("SMART ENERGY - DATA GENERATOR")

    print("=" * 60)

    print("Profile:", profile_name)

    print("Meters:", meter_count)

    print("Days:", days)

    print("Interval:", interval)

    print("Expected readings:", expected)

    print("Hot days:", hot_days.tolist())

    print("Anomaly plan:", anomaly_summary)

    with pq.ParquetWriter(

        reading_path,

        READING_SCHEMA,

        compression="snappy"

    ) as reading_writer, pq.ParquetWriter(

        truth_path,

        ANOMALY_SCHEMA,

        compression="snappy"

    ) as truth_writer:

        for meter_index, meter in enumerate(

            meters.itertuples(index=False)

        ):

            start = (

                meter_index * samples_per_meter

            )

            end = start + samples_per_meter

            meter_labels = labels[start:end]

            readings, truth = (

                generate_meter_readings(

                    meter,

                    features,

                    meter_labels,

                    meter_index,

                    interval,

                    hot_days,

                    rng

                )

            )

            reading_table = pa.Table.from_pandas(

                readings,

                schema=READING_SCHEMA,

                preserve_index=False

            )

            truth_table = pa.Table.from_pandas(

                truth,

                schema=ANOMALY_SCHEMA,

                preserve_index=False

            )

            reading_batches.append(

                reading_table

            )

            truth_batches.append(

                truth_table

            )

            raw_rows += len(readings)

            truth_rows += len(truth)

            completed = meter_index + 1

            # Write every 32 meters.

            if (

                completed % 32 == 0

                or completed == meter_count

            ):

                reading_writer.write_table(

                    pa.concat_tables(

                        reading_batches

                    )

                )

                truth_writer.write_table(

                    pa.concat_tables(

                        truth_batches

                    )

                )

                reading_batches.clear()

                truth_batches.clear()

            if (

                completed % 100 == 0

                or completed == meter_count

            ):

                print(

                    f"[{completed}/{meter_count}] "

                    f"Rows: {raw_rows:,} "

                    f"Progress: "

                    f"{completed / meter_count * 100:.2f}%"

                )

    expected_raw = (

        expected

        - anomaly_summary["MISSING"]

        + anomaly_summary["DUPLICATE"]

    )

    expected_unique = (

        expected

        - anomaly_summary["MISSING"]

    )

    assert raw_rows == expected_raw

    assert truth_rows == sum(

        anomaly_summary.values()

    )

    seconds = time.perf_counter() - started

    manifest = {

        "profile": profile_name,

        "random_seed": config[
            "project"
        ]["random_seed"],

        "start_date": str(

            config["simulation"]["start_date"]

        ),

        "meters": meter_count,

        "days": days,

        "interval_minutes": interval,

        "samples_per_meter": samples_per_meter,

        "expected_readings": expected,

        "raw_rows": raw_rows,

        "expected_unique_readings": expected_unique,

        "ground_truth_rows": truth_rows,

        "anomalies": anomaly_summary,

        "hot_day_indices": hot_days.tolist(),

        "generation_seconds": round(seconds, 3),

        "rows_per_second": round(

            raw_rows / max(seconds, 0.001),

            2

        ),

        "reading_file_mb": round(

            reading_path.stat().st_size / 1024**2,

            3

        )

    }

    manifest_path = (

        root / "manifest.json"

    )

    with open(

        manifest_path,

        "w",

        encoding="utf-8"

    ) as file:

        json.dump(

            manifest,

            file,

            indent=4

        )

    print("\n===== GENERATION SUMMARY =====")

    print(json.dumps(manifest, indent=4))

    print("\nM03_05_GENERATOR_PASS")
if __name__ == "__main__":

    parser = argparse.ArgumentParser(

        description="Smart Energy Data Generator"

    )

    parser.add_argument(

        "--profile",

        choices=[

            "DEV",

            "TEST",

            "LARGE"

        ],

        default="DEV"

    )

    args = parser.parse_args()

    generate(args.profile)