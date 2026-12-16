import argparse
import csv
import hashlib
import json
import math
import statistics
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

import yaml

from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from storage.filesystem import StorageFileSystem


CONFIG_FILE = (
    ROOT
    / "02_config"
    / "benchmark"
    / "batch_benchmark.yaml"
)

EVIDENCE = ROOT / "06_tests" / "evidence" / "M17"

STRATEGIES = ["BASELINE", "OPTIMIZED"]


# =========================================================
# 01. Utility functions
# =========================================================

def utc_now():

    return datetime.now(timezone.utc).isoformat()


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def save_json(path, data):

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary = path.with_suffix(".json.tmp")

    temporary.write_text(
        json.dumps(
            data,
            indent=2,
            ensure_ascii=False
        ),
        encoding="utf-8"
    )

    temporary.replace(path)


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


def load_config():

    return yaml.safe_load(
        CONFIG_FILE.read_text(
            encoding="utf-8-sig"
        )
    )["benchmark"]


def parse_args():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        choices=[
            "SMALL",
            "MEDIUM",
            "LARGE",
            "ALL"
        ],
        default="ALL"
    )

    return parser.parse_args()


# =========================================================
# 02. Upstream acceptance
# =========================================================

def validate_upstream(config):

    path = (
        ROOT
        / "06_tests"
        / "evidence"
        / "M16"
        / "M16_final_acceptance.json"
    )

    accepted = read_json(path)

    if (
        accepted["status"] != "PASS"
        or accepted["generator_version"] != "2.0.0"
        or accepted["validation_checks"] != 102
        or accepted["checksum_verified_files"] != 15
        or accepted["total_raw_rows"] != 9216000
        or accepted["hdfs_health"] != "HEALTHY"
    ):

        raise RuntimeError(
            "M16 acceptance incomplete"
        )

    if (
        accepted["benchmark_hdfs_root"].rstrip("/")
        != config["hdfs_root"].rstrip("/")
    ):

        raise RuntimeError(
            "Benchmark HDFS root mismatch"
        )

    profiles = {
        item["profile"]: item
        for item in accepted["dataset_profiles"]
    }

    if set(profiles) != {
        "SMALL", "MEDIUM", "LARGE"
    }:

        raise RuntimeError(
            "Invalid accepted profile inventory"
        )

    for profile, spec in config["profiles"].items():

        if (
            profiles[profile]["raw_rows"]
            != spec["expected_rows"]
            or profiles[profile]["meters"]
            != spec["expected_meters"]
        ):

            raise RuntimeError(
                f"Profile configuration mismatch: {profile}"
            )

    return accepted


# =========================================================
# 03. Result comparison
# =========================================================

def compare_results(reference, candidate, config):

    if len(reference) != len(candidate):

        return False

    absolute = config["validation"][
        "absolute_tolerance"
    ]

    relative = config["validation"][
        "relative_tolerance"
    ]

    for expected, actual in zip(
        reference,
        candidate
    ):

        if set(expected) != set(actual):

            return False

        for name, expected_value in expected.items():

            actual_value = actual[name]

            if isinstance(expected_value, float):

                if not isinstance(
                    actual_value,
                    (int, float)
                ):

                    return False

                if not math.isclose(
                    expected_value,
                    actual_value,
                    rel_tol=relative,
                    abs_tol=absolute
                ):

                    return False

            elif expected_value != actual_value:

                return False

    return True


def result_fingerprint(rows):

    # Exact fingerprint for audit only.
    # Floating-point equivalence is tested separately.

    content = json.dumps(
        rows,
        sort_keys=True,
        separators=(",", ":")
    )

    return hashlib.sha256(
        content.encode("utf-8")
    ).hexdigest()


# =========================================================
# 04. Business aggregation query
# =========================================================

def build_query(
    spark,
    reading_path,
    meter_path,
    strategy
):

    reading = spark.read.parquet(
        reading_path
    ).select(
        "event_id",
        "meter_id",
        "kwh_total"
    )

    meters = spark.read.option(
        "header",
        True
    ).schema(
        """
        meter_id STRING,
        zone_id STRING,
        customer_type STRING,
        capacity_kw DOUBLE
        """
    ).csv(
        meter_path
    ).select(
        "meter_id",
        "zone_id",
        "customer_type"
    )

    input_partitions = (
        reading.rdd.getNumPartitions()
    )

    if strategy == "BASELINE":

        joined = reading.hint(
            "MERGE"
        ).join(

            meters.hint("MERGE"),

            "meter_id",

            "inner"

        )

    elif strategy == "OPTIMIZED":

        joined = reading.join(

            F.broadcast(meters),

            "meter_id",

            "inner"

        )

    else:

        raise ValueError(strategy)

    result = joined.groupBy(

        "zone_id",

        "customer_type"

    ).agg(

        F.count("*").alias(
            "reading_count"
        ),

        F.countDistinct("meter_id").alias(
            "active_meters"
        ),

        F.min("kwh_total").alias(
            "min_register_kwh"
        ),

        F.max("kwh_total").alias(
            "max_register_kwh"
        ),

        F.avg("kwh_total").alias(
            "avg_register_kwh"
        )

    )

    return result, input_partitions


# =========================================================
# 05. Single benchmark execution
# =========================================================

def execute_run(
    spark,
    config,
    profile,
    strategy,
    iteration,
    phase,
    reference,
    run_dir,
    raw_size_bytes,
    meter_size_bytes
):

    spec = config["profiles"][profile]

    base = (
        f"{config['hdfs_root']}/{profile}"
    )

    reading_path = (
        f"{base}/raw/reading.parquet"
    )

    meter_path = (
        f"{base}/reference/meter.csv"
    )

    spark.catalog.clearCache()

    # Measure DataFrame construction and planning
    # separately from result materialization.

    prepare_started = time.perf_counter()

    query, input_partitions = build_query(
        spark,
        reading_path,
        meter_path,
        strategy
    )

    plan = (
        query._jdf
        .queryExecution()
        .executedPlan()
        .toString()
    )

    expected_operator = config[
        "strategies"
    ][strategy]["expected_operator"]

    plan_match = (
        expected_operator in plan
    )

    preparation_seconds = (
        time.perf_counter() - prepare_started
    )

    if not plan_match:

        raise AssertionError(
            f"Unexpected execution plan: "
            f"{profile}/{strategy}"
        )

    # Start the main timed action.

    started = time.perf_counter()

    collected = query.collect()

    processing_seconds = (
        time.perf_counter() - started
    )

    rows = sorted(

        [row.asDict() for row in collected],

        key=lambda row: (
            row["zone_id"],
            row["customer_type"]
        )

    )

    total_readings = sum(
        row["reading_count"]
        for row in rows
    )

    active_meters = sum(
        row["active_meters"]
        for row in rows
    )

    if total_readings != spec["expected_rows"]:

        raise AssertionError(
            "Joined row count mismatch"
        )

    if active_meters != spec["expected_meters"]:

        raise AssertionError(
            "Active meter count mismatch"
        )

    if reference is None:

        result_equal = True

    else:

        result_equal = compare_results(
            reference,
            rows,
            config
        )

    if not result_equal:

        raise AssertionError(
            f"Different business results: "
            f"{profile}/{strategy}"
        )

    # Save evidence outside timed processing.

    name = (
        f"{profile}_{strategy}_"
        f"{phase}_{iteration:02d}"
    )

    plan_path = (
        run_dir / "plans" / f"{name}.txt"
    )

    plan_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    plan_path.write_text(
        plan,
        encoding="utf-8"
    )

    result_path = (
        run_dir
        / "results"
        / f"{name}.json"
    )

    save_json(
        result_path,
        rows
    )

    record = {

        "profile": profile,

        "strategy": strategy,

        "phase": phase,

        "iteration": iteration,

        "input_rows": spec["expected_rows"],

        "input_meters": spec["expected_meters"],

        "raw_size_bytes": raw_size_bytes,

        "meter_size_bytes": meter_size_bytes,

        "input_partitions": input_partitions,

        "output_groups": len(rows),

        "joined_rows": total_readings,

        "active_meters": active_meters,

        "join_operator": expected_operator,

        "plan_match": plan_match,

        "result_equal": result_equal,

        "preparation_seconds": round(
            preparation_seconds,
            6
        ),

        "processing_seconds": round(
            processing_seconds,
            6
        ),

        "query_total_seconds": round(
            preparation_seconds
            + processing_seconds,
            6
        ),

        "rows_per_second": round(
            spec["expected_rows"]
            / max(processing_seconds, 1e-9),
            2
        ),

        "result_sha256": result_fingerprint(rows),

        "plan_file": str(
            plan_path.relative_to(ROOT)
        ),

        "result_file": str(
            result_path.relative_to(ROOT)
        ),

        "checked_at_utc": utc_now(),

        "status": "PASS"

    }

    print(

        f"[PASS] {profile:6s} "

        f"{strategy:9s} "

        f"{phase:8s} "

        f"run={iteration} | "

        f"{processing_seconds:.3f}s | "

        f"{record['rows_per_second']:,.0f} rows/s | "

        f"{expected_operator}",

        flush=True

    )

    return record, rows


# =========================================================
# 06. Performance statistics
# =========================================================

def summarize_runs(records):

    measured = [

        item

        for item in records

        if item["phase"] == "MEASURED"

    ]

    profiles = list(dict.fromkeys(

        item["profile"]

        for item in measured

    ))

    results = []

    for profile in profiles:

        grouped = {}

        for strategy in STRATEGIES:

            runs = [

                item

                for item in measured

                if item["profile"] == profile

                and item["strategy"] == strategy

            ]

            if len(runs) != 3:

                raise AssertionError(
                    "Invalid measured run count"
                )

            times = [

                item["processing_seconds"]

                for item in runs

            ]

            totals = [

                item["query_total_seconds"]

                for item in runs

            ]

            median = statistics.median(times)

            grouped[strategy] = {

                "runs": len(runs),

                "median_seconds": median,

                "median_query_total_seconds": (
                    statistics.median(totals)
                ),

                "minimum_seconds": min(times),

                "maximum_seconds": max(times),

                "mean_seconds": statistics.mean(times),

                "stdev_seconds": statistics.stdev(times),

                "median_throughput": (
                    runs[0]["input_rows"]
                    / max(median, 1e-9)
                ),

                "input_rows": runs[0]["input_rows"],

                "input_partitions": runs[0][
                    "input_partitions"
                ],

                "raw_size_bytes": runs[0][
                    "raw_size_bytes"
                ],

                "meter_size_bytes": runs[0][
                    "meter_size_bytes"
                ]

            }

        baseline = grouped["BASELINE"]

        optimized = grouped["OPTIMIZED"]

        speedup = (

            baseline["median_seconds"]

            / max(
                optimized["median_seconds"],
                1e-9
            )

        )

        improvement = (

            1

            - optimized["median_seconds"]

            / max(
                baseline["median_seconds"],
                1e-9
            )

        ) * 100

        results.append({

            "profile": profile,

            "input_rows": baseline["input_rows"],

            "raw_size_mib": round(
                baseline["raw_size_bytes"] / 1024**2,
                4
            ),

            "meter_size_mib": round(
                baseline["meter_size_bytes"] / 1024**2,
                4
            ),

            "input_partitions": baseline[
                "input_partitions"
            ],

            "baseline_runs": baseline["runs"],

            "optimized_runs": optimized["runs"],

            "baseline_median_seconds": round(
                baseline["median_seconds"],
                6
            ),

            "optimized_median_seconds": round(
                optimized["median_seconds"],
                6
            ),

            "baseline_median_total_seconds": round(
                baseline["median_query_total_seconds"],
                6
            ),

            "optimized_median_total_seconds": round(
                optimized["median_query_total_seconds"],
                6
            ),

            "baseline_mean_seconds": round(
                baseline["mean_seconds"],
                6
            ),

            "optimized_mean_seconds": round(
                optimized["mean_seconds"],
                6
            ),

            "baseline_stdev_seconds": round(
                baseline["stdev_seconds"],
                6
            ),

            "optimized_stdev_seconds": round(
                optimized["stdev_seconds"],
                6
            ),

            "baseline_throughput": round(
                baseline["median_throughput"],
                2
            ),

            "optimized_throughput": round(
                optimized["median_throughput"],
                2
            ),

            "speedup": round(
                speedup,
                4
            ),

            "runtime_reduction_pct": round(
                improvement,
                4
            ),

            "result_equal": True,

            "status": "PASS"

        })

    return results


# =========================================================
# 07. Main benchmark controller
# =========================================================

def main():

    args = parse_args()

    config = load_config()

    accepted = validate_upstream(config)

    execution = config["execution"]

    if (
        execution["warmup_runs"] != 1
        or execution["measured_runs"] != 3
    ):

        raise ValueError(
            "Expected 1 warmup and 3 measured runs"
        )

    profiles = (

        list(config["profiles"].keys())

        if args.profile == "ALL"

        else [args.profile]

    )

    run_id = uuid.uuid4().hex

    run_dir = (
        EVIDENCE / "runs" / run_id
    )

    run_dir.mkdir(
        parents=True,
        exist_ok=False
    )

    records = []

    performance = []

    error = None

    spark = None

    overall_started = time.perf_counter()

    initialization_seconds = None

    effective_config = {}

    try:

        initialization_started = (
            time.perf_counter()
        )

        spark = create_spark(

            "M17_CONTROLLED_BATCH_BENCHMARK",

            master=execution["master"],

            driver_memory=execution[
                "driver_memory"
            ],

            shuffle_partitions=execution[
                "shuffle_partitions"
            ]

        )

        fs = StorageFileSystem(spark)

        settings = {

            "spark.sql.adaptive.enabled": "false",

            "spark.sql.autoBroadcastJoinThreshold": "-1",

            "spark.sql.join.preferSortMergeJoin": "true",

            "spark.sql.shuffle.partitions": str(
                execution["shuffle_partitions"]
            ),

            "spark.sql.session.timeZone": "UTC"

        }

        for key, value in settings.items():

            spark.conf.set(key, value)

            effective_config[key] = (
                spark.conf.get(key)
            )

            if effective_config[key] != value:

                raise RuntimeError(
                    f"Spark config mismatch: {key}"
                )

        if (
            spark.sparkContext.master
            != execution["master"]
        ):

            raise RuntimeError(
                "Spark master mismatch"
            )

        effective_config["spark.master"] = (
            spark.sparkContext.master
        )

        effective_config["spark.driver.memory"] = (
            spark.sparkContext.getConf().get(
                "spark.driver.memory",
                "UNKNOWN"
            )
        )

        if (
            effective_config["spark.driver.memory"]
            != execution["driver_memory"]
        ):

            raise RuntimeError(
                "Spark driver memory mismatch"
            )

        initialization_seconds = (
            time.perf_counter()
            - initialization_started
        )

        print(
            f"Spark initialization: "
            f"{initialization_seconds:.3f}s"
        )

        accepted_profiles = {

            item["profile"]: item

            for item in accepted[
                "dataset_profiles"
            ]

        }

        for profile in profiles:

            print("\n" + "=" * 60)
            print(f"BENCHMARK PROFILE: {profile}")
            print("=" * 60)

            base = (
                f"{config['hdfs_root']}/{profile}"
            )

            reading_path = (
                f"{base}/raw/reading.parquet"
            )

            meter_path = (
                f"{base}/reference/meter.csv"
            )

            for path in [
                reading_path,
                meter_path
            ]:

                if (
                    not fs.exists(path)
                    or fs.get_scheme(path) != "hdfs"
                ):

                    raise RuntimeError(
                        f"Invalid HDFS input: {path}"
                    )

            raw_bytes = fs.content_summary(
                reading_path
            )["size_bytes"]

            meter_bytes = fs.content_summary(
                meter_path
            )["size_bytes"]

            if (
                raw_bytes
                != accepted_profiles[
                    profile
                ]["raw_size_bytes"]
            ):

                raise AssertionError(
                    "HDFS input size mismatch"
                )

            expected_meter = [

                item

                for item in accepted_profiles[
                    profile
                ]["source_files"]

                if item["relative_path"]
                == "reference/meter.csv"

            ]

            if (
                len(expected_meter) != 1
                or meter_bytes
                != expected_meter[0]["size_bytes"]
            ):

                raise AssertionError(
                    "HDFS meter size mismatch"
                )

            reference = None

            # Warm-up once for each strategy.

            for strategy in STRATEGIES:

                record, rows = execute_run(

                    spark,

                    config,

                    profile,

                    strategy,

                    1,

                    "WARMUP",

                    reference,

                    run_dir,

                    raw_bytes,

                    meter_bytes

                )

                if reference is None:

                    reference = rows

                records.append(record)

                save_csv(
                    run_dir / "benchmark_runs.csv",
                    records
                )

            # Alternate execution order to reduce bias.

            for iteration in range(1, 4):

                order = (

                    STRATEGIES

                    if iteration % 2 == 1

                    else list(reversed(STRATEGIES))

                )

                for strategy in order:

                    record, _ = execute_run(

                        spark,

                        config,

                        profile,

                        strategy,

                        iteration,

                        "MEASURED",

                        reference,

                        run_dir,

                        raw_bytes,

                        meter_bytes

                    )

                    records.append(record)

                    save_csv(
                        run_dir / "benchmark_runs.csv",
                        records
                    )

        performance = summarize_runs(records)

        save_csv(

            run_dir / "benchmark_summary.csv",

            performance

        )

    except Exception as exc:

        error = str(exc)

        print(f"[ERROR] {error}", flush=True)

    finally:

        if spark is not None:

            spark.stop()

    measured = [

        item for item in records

        if item["phase"] == "MEASURED"

    ]

    warmups = [

        item for item in records

        if item["phase"] == "WARMUP"

    ]

    expected_measured = len(profiles) * 6

    expected_warmup = len(profiles) * 2

    passed = (

        error is None

        and len(measured) == expected_measured

        and len(warmups) == expected_warmup

        and len(performance) == len(profiles)

        and all(

            item["status"] == "PASS"

            and item["plan_match"]

            and item["result_equal"]

            for item in records

        )

    )

    manifest = {

        "module": "M17",

        "run_id": run_id,

        "scope": args.profile,

        "storage": "HDFS",

        "hdfs_root": config["hdfs_root"],

        "generator_version": "2.0.0",

        "profiles": profiles,

        "spark_configuration": effective_config,

        "initialization_seconds": (
            round(initialization_seconds, 6)
            if initialization_seconds is not None
            else None
        ),

        "expected_measured_runs": expected_measured,

        "measured_runs": len(measured),

        "expected_warmup_runs": expected_warmup,

        "warmup_runs": len(warmups),

        "result_equality": passed,

        "performance": performance,

        "runs": records,

        "evidence_directory": str(
            run_dir.relative_to(ROOT)
        ),

        "duration_seconds": round(
            time.perf_counter() - overall_started,
            3
        ),

        "limitations": [

            "Spark local mode",

            "Single DataNode HDFS",

            "Operating system cache not cleared",

            "Warm-cache benchmark after warmup",

            "Raw register aggregation, not billed consumption",

            "Floating point results compared with tolerance"

        ],

        "error": error,

        "checked_at_utc": utc_now(),

        "status": "PASS" if passed else "FAIL"

    }

    save_json(

        run_dir / "benchmark_manifest.json",

        manifest

    )

    if not passed:

        raise RuntimeError(
            f"Benchmark failed: {error}"
        )

    # Only accepted runs become latest evidence.

    save_json(

        EVIDENCE /
        f"batch_benchmark_{args.profile}.json",

        manifest

    )

    save_csv(

        EVIDENCE /
        f"batch_benchmark_{args.profile}_runs.csv",

        records

    )

    save_csv(

        EVIDENCE /
        f"batch_benchmark_{args.profile}_summary.csv",

        performance

    )

    print("\n===== BENCHMARK SUMMARY =====")

    for item in performance:

        print(

            f"{item['profile']:6s} | "

            f"Baseline="
            f"{item['baseline_median_seconds']:.3f}s | "

            f"Optimized="
            f"{item['optimized_median_seconds']:.3f}s | "

            f"Speedup={item['speedup']:.3f}x"

        )

    print(
        f"Measured runs: {len(measured)}"
    )

    print(
        f"Warm-up runs: {len(warmups)}"
    )

    print(
        f"Evidence: {run_dir}"
    )

    print(
        f"M17_BATCH_BENCHMARK_"
        f"{args.profile}_PASS"
    )


if __name__ == "__main__":

    main()