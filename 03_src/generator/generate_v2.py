import argparse
import hashlib
import json
import math
import sys
import time
import uuid

from datetime import date, timedelta, datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


SRC_ROOT = Path(__file__).resolve().parents[1]

ROOT = SRC_ROOT.parent

sys.path.insert(0, str(SRC_ROOT))


from common.config import load_config

from generator.generate_reference import generate_tariffs

from generator.generate_readings import (
    generate_meter_readings,
    READING_SCHEMA,
    ANOMALY_SCHEMA
)

from generator.time_series import (
    build_time_index,
    build_time_features
)

from generator.anomaly_engine import ANOMALY_CODES


GENERATOR_VERSION = "2.0.0"

ANOMALY_NAMES = [
    "MISSING",
    "DUPLICATE",
    "RESET",
    "SPIKE",
    "LATE"
]


# =========================================================
# 01. COMMAND LINE INTERFACE
# =========================================================

def parse_args():

    config = load_config()

    parser = argparse.ArgumentParser(
        description="Smart Energy Data Generator V2"
    )

    parser.add_argument(
        "--profile",
        default="DEV",
        choices=list(config["profiles"].keys())
    )

    parser.add_argument("--seed", type=int)
    parser.add_argument("--n", type=int)
    parser.add_argument("--meters", type=int)

    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)

    parser.add_argument("--interval", type=int)
    parser.add_argument("--output", type=Path)

    parser.add_argument(
        "--batch-size",
        type=int,
        default=100000
    )

    for name in ANOMALY_NAMES:

        parser.add_argument(
            f"--{name.lower()}-rate",
            type=float
        )

    parser.add_argument(
        "--dry-run",
        action="store_true"
    )

    return parser.parse_args()


# =========================================================
# 02. CONFIGURATION RESOLUTION
# =========================================================

def resolve_settings(args):

    config = load_config()

    profile = config["profiles"][args.profile]

    seed = (
        args.seed
        if args.seed is not None
        else config["project"]["random_seed"]
    )

    interval = (
        args.interval
        if args.interval is not None
        else profile["interval_minutes"]
    )

    start = (
        args.start
        or date.fromisoformat(
            str(config["simulation"]["start_date"])
        )
    )

    end = (
        args.end
        or start + timedelta(days=profile["days"])
    )

    days = (end - start).days

    if days <= 0:
        raise ValueError("End must be after start")

    if (
        not 15 <= interval <= 60
        or 1440 % interval != 0
    ):
        raise ValueError("Invalid reading interval")

    samples_per_meter = days * (1440 // interval)

    meters = (
        args.meters
        if args.meters is not None
        else profile["meters"]
    )

    if args.n is not None:

        if args.n <= 0:
            raise ValueError("n must be positive")

        if args.n % samples_per_meter != 0:

            raise ValueError(
                "n must be divisible by samples per meter"
            )

        inferred_meters = (
            args.n // samples_per_meter
        )

        if (
            args.meters is not None
            and args.meters != inferred_meters
        ):

            raise ValueError(
                "Conflicting --n and --meters"
            )

        meters = inferred_meters

    if meters <= 0:
        raise ValueError("Invalid meter count")

    if seed < 0:
        raise ValueError("Seed must be non-negative")

    if args.batch_size <= 0:
        raise ValueError("Invalid batch size")

    expected = meters * samples_per_meter

    if expected > np.iinfo(np.int64).max:
        raise ValueError("Event ID exceeds int64 range")

    rates = {}

    for name in ANOMALY_NAMES:

        key = f"{name.lower()}_rate"

        value = getattr(args, key)

        if value is None:

            value = config["data_quality"][key]

        if not math.isfinite(value) or not 0 <= value <= 1:

            raise ValueError(
                f"Invalid rate: {key}"
            )

        rates[key] = value

    counts = {

        name: int(
            round(
                expected *
                rates[f"{name.lower()}_rate"]
            )
        )

        for name in ANOMALY_NAMES

    }

    eligible = meters * (samples_per_meter - 1)

    if sum(counts.values()) > eligible:

        raise ValueError(
            "Too many anomalies for eligible intervals"
        )

    output = (

        args.output

        or ROOT / "04_data" / args.profile

    ).resolve()

    return {

        "profile": args.profile,

        "seed": seed,

        "meters": meters,

        "zones": config["simulation"]["zones"],

        "distribution": config[
            "simulation"
        ]["customer_distribution"],

        "start": start.isoformat(),

        "end_exclusive": end.isoformat(),

        "days": days,

        "interval_minutes": interval,

        "samples_per_meter": samples_per_meter,

        "expected_readings": expected,

        "batch_size": args.batch_size,

        "rates": rates,

        "anomaly_counts": counts,

        "output": str(output)

    }


# =========================================================
# 03. GENERATE METER REFERENCE
# =========================================================

def generate_meters(settings, rng):

    meter_count = settings["meters"]

    zone_count = settings["zones"]

    distribution = settings["distribution"]

    if zone_count <= 0:
        raise ValueError("Invalid zone count")

    customer_types = [

        "RESIDENTIAL",

        "COMMERCIAL",

        "INDUSTRIAL"

    ]

    weights = np.array([

        distribution[name]

        for name in customer_types

    ], dtype=float)

    if (
        not np.isfinite(weights).all()
        or (weights < 0).any()
        or not np.isclose(weights.sum(), 1.0)
    ):

        raise ValueError(
            "Invalid customer distribution"
        )

    allocation = weights * meter_count

    counts = np.floor(allocation).astype(int)

    remaining = meter_count - int(counts.sum())

    order = np.argsort(
        -(allocation - counts),
        kind="stable"
    )

    counts[order[:remaining]] += 1

    types = np.repeat(
        customer_types,
        counts
    )

    rng.shuffle(types)

    zone_numbers = (
        np.arange(meter_count) % zone_count
    ) + 1

    rng.shuffle(zone_numbers)

    capacities = np.zeros(
        meter_count,
        dtype=np.float64
    )

    ranges = {

        "RESIDENTIAL": (3, 12),

        "COMMERCIAL": (15, 60),

        "INDUSTRIAL": (80, 300)

    }

    for name, limits in ranges.items():

        mask = types == name

        capacities[mask] = rng.uniform(

            limits[0],

            limits[1],

            size=int(mask.sum())

        )

    meters = pd.DataFrame({

        "meter_id": [

            f"METER_{i:05d}"

            for i in range(1, meter_count + 1)

        ],

        "zone_id": [

            f"ZONE_{zone:02d}"

            for zone in zone_numbers

        ],

        "customer_type": types,

        "capacity_kw": capacities.round(2)

    })

    return meters


# =========================================================
# 04. BOUNDED ANOMALY ALLOCATION
# =========================================================

class AnomalyAllocator:

    def __init__(
        self,
        meter_count,
        samples_per_meter,
        counts,
        rng
    ):

        self.meter_count = meter_count

        self.samples_per_meter = samples_per_meter

        self.rng = rng

        eligible = (
            meter_count * (samples_per_meter - 1)
        )

        abnormal = sum(counts.values())

        self.remaining = np.array(

            [eligible - abnormal]

            + [counts[name] for name in ANOMALY_NAMES],

            dtype=np.int64

        )

        self.names = ["NORMAL"] + ANOMALY_NAMES

    def next_meter(self):

        eligible = self.samples_per_meter - 1

        if self.remaining.sum() < eligible:

            raise RuntimeError(
                "Anomaly allocation exhausted"
            )

        allocated = self.rng.multivariate_hypergeometric(

            self.remaining,

            eligible

        )

        self.remaining -= allocated

        labels = np.zeros(

            self.samples_per_meter,

            dtype=np.uint8

        )

        codes = [

            ANOMALY_CODES[name]

            for name in self.names

        ]

        positions = np.repeat(

            np.array(codes, dtype=np.uint8),

            allocated

        )

        self.rng.shuffle(positions)

        # First reading remains NORMAL.

        labels[1:] = positions

        return labels

    def validate_complete(self):

        if np.any(self.remaining != 0):

            raise AssertionError(
                "Incomplete anomaly allocation"
            )


# =========================================================
# 05. PARQUET WRITER
# =========================================================

def flush_frames(writer, frames, schema):

    if not frames:
        return 0

    data = pd.concat(
        frames,
        ignore_index=True
    )

    table = pa.Table.from_pandas(

        data,

        schema=schema,

        preserve_index=False

    )

    writer.write_table(table)

    rows = len(data)

    frames.clear()

    return rows


def sha256_file(path):

    digest = hashlib.sha256()

    with path.open("rb") as stream:

        for chunk in iter(

            lambda: stream.read(1024 * 1024),

            b""

        ):

            digest.update(chunk)

    return digest.hexdigest()


# =========================================================
# 06. GENERATION ENGINE
# =========================================================

def generate(settings):

    started = time.perf_counter()

    output = Path(settings["output"])

    if output.exists():

        raise FileExistsError(

            f"Output already exists: {output}. "

            "Choose a new output directory."

        )

    run_id = uuid.uuid4().hex

    staging = output.parent / (

        f".staging_{output.name}_{run_id}"

    )

    output.parent.mkdir(

        parents=True,

        exist_ok=True

    )

    staging.mkdir(exist_ok=False)

    for layer in [

        "raw",

        "reference",

        "ground_truth"

    ]:

        (staging / layer).mkdir()

    seed_sequence = np.random.SeedSequence(

        settings["seed"]

    )

    reference_seed, anomaly_seed, reading_seed, weather_seed = (

        seed_sequence.spawn(4)

    )

    reference_rng = np.random.default_rng(

        reference_seed

    )

    anomaly_rng = np.random.default_rng(

        anomaly_seed

    )

    reading_rng = np.random.default_rng(

        reading_seed

    )

    weather_rng = np.random.default_rng(

        weather_seed

    )

    # -----------------------------------------------------
    # Reference data
    # -----------------------------------------------------

    meters = generate_meters(

        settings,

        reference_rng

    )

    tariffs = generate_tariffs()

    meters.to_csv(

        staging / "reference" / "meter.csv",

        index=False,

        encoding="utf-8"

    )

    tariffs.to_csv(

        staging / "reference" / "tariff.csv",

        index=False,

        encoding="utf-8"

    )

    # -----------------------------------------------------
    # Time-series features
    # -----------------------------------------------------

    timestamps = build_time_index(

        settings["start"],

        settings["days"],

        settings["interval_minutes"]

    )

    features = build_time_features(

        timestamps

    )

    hot_day_count = max(

        1,

        round(settings["days"] * 0.15)

    )

    hot_days = np.sort(

        weather_rng.choice(

            settings["days"],

            size=hot_day_count,

            replace=False

        )

    )

    allocator = AnomalyAllocator(

        settings["meters"],

        settings["samples_per_meter"],

        settings["anomaly_counts"],

        anomaly_rng

    )

    reading_path = (

        staging / "raw" / "reading.parquet"

    )

    truth_path = (

        staging / "ground_truth" / "anomaly.parquet"

    )

    reading_buffer = []

    truth_buffer = []

    buffered_rows = 0

    buffered_truth_rows = 0

    raw_rows = 0

    truth_rows = 0

    # -----------------------------------------------------
    # Write data incrementally.
    # -----------------------------------------------------

    with pq.ParquetWriter(

        reading_path,

        READING_SCHEMA,

        compression="snappy"

    ) as reading_writer, pq.ParquetWriter(

        truth_path,

        ANOMALY_SCHEMA,

        compression="snappy"

    ) as truth_writer:

        for index, meter in enumerate(

            meters.itertuples(index=False)

        ):

            labels = allocator.next_meter()

            readings, truth = generate_meter_readings(

                meter=meter,

                features=features,

                labels=labels,

                meter_index=index,

                interval_minutes=settings[
                    "interval_minutes"
                ],

                hot_days=hot_days,

                rng=reading_rng

            )

            reading_buffer.append(readings)

            truth_buffer.append(truth)

            buffered_rows += len(readings)

            buffered_truth_rows += len(truth)

            if buffered_rows >= settings["batch_size"]:

                raw_rows += flush_frames(

                    reading_writer,

                    reading_buffer,

                    READING_SCHEMA

                )

                buffered_rows = 0

            if buffered_truth_rows >= settings["batch_size"]:

                truth_rows += flush_frames(

                    truth_writer,

                    truth_buffer,

                    ANOMALY_SCHEMA

                )

                buffered_truth_rows = 0

            if (

                (index + 1) % 100 == 0

                or index + 1 == settings["meters"]

            ):

                print(

                    f"[PROGRESS] "

                    f"{index + 1:,}/"

                    f"{settings['meters']:,} meters",

                    flush=True

                )

        raw_rows += flush_frames(

            reading_writer,

            reading_buffer,

            READING_SCHEMA

        )

        truth_rows += flush_frames(

            truth_writer,

            truth_buffer,

            ANOMALY_SCHEMA

        )

    allocator.validate_complete()

    # -----------------------------------------------------
    # Metadata validation
    # -----------------------------------------------------

    anomaly_counts = settings["anomaly_counts"]

    expected_unique = (

        settings["expected_readings"]

        - anomaly_counts["MISSING"]

    )

    expected_raw = (

        expected_unique

        + anomaly_counts["DUPLICATE"]

    )

    expected_truth = sum(

        anomaly_counts.values()

    )

    if raw_rows != expected_raw:

        raise AssertionError(

            "Raw row count mismatch"

        )

    if truth_rows != expected_truth:

        raise AssertionError(

            "Ground truth row count mismatch"

        )

    if pq.ParquetFile(

        reading_path

    ).metadata.num_rows != expected_raw:

        raise AssertionError(

            "Reading Parquet metadata mismatch"

        )

    if pq.ParquetFile(

        truth_path

    ).metadata.num_rows != expected_truth:

        raise AssertionError(

            "Ground truth metadata mismatch"

        )

    files = []

    for path in [

        reading_path,

        truth_path,

        staging / "reference" / "meter.csv",

        staging / "reference" / "tariff.csv"

    ]:

        files.append({

            "relative_path": path.relative_to(

                staging

            ).as_posix(),

            "size_bytes": path.stat().st_size,

            "sha256": sha256_file(path)

        })

    elapsed = time.perf_counter() - started

    manifest = {

        "module": "M16",

        "generator_version": GENERATOR_VERSION,

        "run_id": run_id,

        "profile": settings["profile"],

        "random_seed": settings["seed"],

        "start_date": settings["start"],

        "end_exclusive": settings["end_exclusive"],

        "meters": settings["meters"],

        "days": settings["days"],

        "interval_minutes": settings[
            "interval_minutes"
        ],

        "samples_per_meter": settings[
            "samples_per_meter"
        ],

        "expected_readings": settings[
            "expected_readings"
        ],

        "raw_rows": raw_rows,

        "expected_unique_readings": expected_unique,

        "ground_truth_rows": truth_rows,

        "anomalies": anomaly_counts,

        "anomaly_rates": settings["rates"],

        "hot_day_indices": hot_days.tolist(),

        "batch_size": settings["batch_size"],

        "generation_seconds": round(elapsed, 3),

        "rows_per_second": round(

            raw_rows / max(elapsed, 1e-9),

            2

        ),

        "reading_file_mb": round(

            reading_path.stat().st_size / 1024**2,

            4

        ),

        "files": files,

        "settings": settings,

        "checked_at_utc": datetime.now(

            timezone.utc

        ).isoformat(),

        "status": "PASS"

    }

    (

        staging / "manifest.json"

    ).write_text(

        json.dumps(

            manifest,

            indent=2,

            ensure_ascii=False

        ),

        encoding="utf-8"

    )

    # Publish completed dataset only.

    if output.exists():

        raise FileExistsError(output)

    staging.rename(output)

    print(json.dumps(

        manifest,

        indent=2,

        ensure_ascii=False

    ))

    print("M16_GENERATOR_V2_PASS")


# =========================================================
# 07. ENTRY POINT
# =========================================================

def main():

    args = parse_args()

    settings = resolve_settings(args)

    print("\n===== GENERATOR V2 CONFIGURATION =====")

    print(json.dumps(

        settings,

        indent=2,

        ensure_ascii=False

    ))

    if args.dry_run:

        print("M16_02_GENERATOR_DRY_RUN_PASS")

        return

    generate(settings)


if __name__ == "__main__":

    main()