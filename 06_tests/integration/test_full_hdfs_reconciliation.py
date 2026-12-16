import argparse
import json
import sys
import time

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, FloatType


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"


IGNORED_METADATA = {
    "batch_id",
    "source_file",
    "bronze_loaded_at"
}


ABS_TOLERANCE = 1e-6
REL_TOLERANCE = 1e-9


# Dataset, grain, expected rows.
DATASETS = [

    ("raw", "reading.parquet", None, 5760000),

    ("bronze", "reading", None, 5760000),

    ("silver", "quality", ["event_id"], 5702400),

    ("silver", "consumption", ["event_id"], 5702400),

    ("silver", "cost", ["event_id"], 5702400),

    ("silver", "anomaly", ["event_id"], 5702400),

    ("quarantine", "reading", None, 57600),

    ("gold", "gold_daily",
     ["event_date"], 60),

    ("gold", "gold_zone_daily",
     ["event_date", "zone_id"], 600),

    ("gold", "gold_customer_daily",
     ["event_date", "customer_type"], 180),

    ("gold", "gold_meter_daily",
     ["event_date", "meter_id"], 120000),

    ("gold", "gold_zone_interval",
     ["zone_id", "event_time"], 28800),

    ("gold", "gold_zone_peak",
     ["zone_id", "event_date"], 600),

    ("gold", "gold_cost_daily",
     ["tariff_date"], 60),

    ("gold", "gold_cost_zone",
     ["tariff_date", "zone_id"], 600),

    ("gold", "gold_cost_customer",
     ["tariff_date", "customer_type"], 180),

    ("gold", "gold_cost_band",
     ["tariff_date", "customer_type", "time_band"], 540),

    ("gold", "gold_anomaly_daily",
     ["event_date", "zone_id", "customer_type"], 1800),

    ("gold", "gold_anomaly_events",
     ["event_id"], 237376),

    ("gold", "gold_anomaly_metrics",
     ["detector"], 4)

]


def require(condition, message):

    if not condition:
        raise AssertionError(message)


def schema_types(df):

    return {
        field.name: field.dataType.simpleString()
        for field in df.schema.fields
    }


def compare_value(left, right, floating):

    if not floating:
        return left.eqNullSafe(right)

    exact = left.eqNullSafe(right)

    finite = (
        left.isNotNull()
        & right.isNotNull()
        & ~F.isnan(left)
        & ~F.isnan(right)
        & (F.abs(left) != float("inf"))
        & (F.abs(right) != float("inf"))
    )

    tolerance = F.greatest(
        F.lit(ABS_TOLERANCE),
        F.greatest(
            F.abs(left),
            F.abs(right)
        ) * REL_TOLERANCE
    )

    approximate = (
        finite
        & (F.abs(left - right) <= tolerance)
    )

    return F.coalesce(
        exact | approximate,
        F.lit(False)
    )


def compare_multiset(local, hdfs):

    # exceptAll preserves duplicate multiplicity.

    local_only = local.exceptAll(hdfs).count()

    hdfs_only = hdfs.exceptAll(local).count()

    return {
        "local_only_rows": local_only,
        "hdfs_only_rows": hdfs_only,
        "mismatched_rows": local_only + hdfs_only,
        "method": "EXACT_MULTISET"
    }


def validate_key(df, keys, rows):

    invalid = F.lit(False)

    for key in keys:
        invalid = invalid | F.col(key).isNull()

    require(
        df.filter(invalid).limit(1).count() == 0,
        f"Null business key: {keys}"
    )

    require(
        df.select(*keys).distinct().count() == rows,
        f"Duplicate business key: {keys}"
    )


def compare_keyed(local, hdfs, keys, rows):

    validate_key(local, keys, rows)
    validate_key(hdfs, keys, rows)

    local = local.withColumn(
        "__local_present",
        F.lit(1)
    ).alias("l")

    hdfs = hdfs.withColumn(
        "__hdfs_present",
        F.lit(1)
    ).alias("r")

    joined = local.join(
        hdfs,
        on=keys,
        how="full"
    )

    missing_local = F.col(
        "l.__local_present"
    ).isNull()

    missing_hdfs = F.col(
        "r.__hdfs_present"
    ).isNull()

    mismatch = F.lit(False)

    expressions = [

        F.sum(
            F.when(missing_local, 1).otherwise(0)
        ).alias("hdfs_only_rows"),

        F.sum(
            F.when(missing_hdfs, 1).otherwise(0)
        ).alias("local_only_rows")

    ]

    floating_types = (DoubleType, FloatType)

    for field in local.schema.fields:

        name = field.name

        if (
            name in keys
            or name == "__local_present"
        ):
            continue

        left = F.col(f"l.`{name}`")
        right = F.col(f"r.`{name}`")

        same = compare_value(
            left,
            right,
            isinstance(
                field.dataType,
                floating_types
            )
        )

        different = ~same

        mismatch = mismatch | different

        expressions.append(

            F.sum(

                F.when(different, 1)
                .otherwise(0)

            ).alias(f"diff__{name}")

        )

    expressions.append(

        F.sum(

            F.when(

                missing_local
                | missing_hdfs
                | mismatch,

                1

            ).otherwise(0)

        ).alias("mismatched_rows")

    )

    stats = joined.agg(
        *expressions
    ).first().asDict()

    return {
        **stats,
        "method": "KEYED_FULL_OUTER_JOIN"
    }


def reconcile_dataset(
    spark,
    fs,
    local_paths,
    hdfs_paths,
    profile,
    layer,
    name,
    grain,
    expected_rows
):

    started = time.perf_counter()

    local_path = local_paths.spark_path(
        profile, layer, name
    )

    hdfs_path = hdfs_paths.dataset(
        profile, layer, name
    )

    result = {
        "layer": layer,
        "dataset": name,
        "local_path": local_path,
        "hdfs_path": hdfs_path,
        "expected_rows": expected_rows,
        "grain": grain,
        "status": "RUNNING"
    }

    try:

        require(
            fs.get_scheme(hdfs_path) == "hdfs",
            "Source is not HDFS"
        )

        local = spark.read.parquet(local_path)
        hdfs = spark.read.parquet(hdfs_path)

        # Check logical field names and types.
        # Column ordering and nullable metadata
        # are not business-value differences.

        require(
            schema_types(local) == schema_types(hdfs),
            "Logical schema mismatch"
        )

        local_rows = local.count()
        hdfs_rows = hdfs.count()

        result.update({
            "local_rows": local_rows,
            "hdfs_rows": hdfs_rows,
            "schema_match": True
        })

        require(
            local_rows == expected_rows
            and hdfs_rows == expected_rows,
            "Row count mismatch"
        )

        ignored = sorted(
            IGNORED_METADATA
            & set(local.columns)
        )

        columns = sorted(
            set(local.columns)
            - IGNORED_METADATA
        )

        local = local.select(*columns)
        hdfs = hdfs.select(*columns)

        result["ignored_metadata"] = ignored
        result["compared_columns"] = len(columns)

        if grain is None:

            comparison = compare_multiset(
                local, hdfs
            )

        else:

            comparison = compare_keyed(
                local,
                hdfs,
                grain,
                expected_rows
            )

        result.update(comparison)

        require(
            comparison["mismatched_rows"] == 0,
            "Record-level reconciliation mismatch"
        )

        result["status"] = "PASS"

    except Exception as exc:

        result["status"] = "FAIL"
        result["error"] = str(exc)

    result["duration_seconds"] = round(
        time.perf_counter() - started,
        3
    )

    print(
        f"[{result['status']}] "
        f"{layer}/{name} | "
        f"{result['duration_seconds']}s",
        flush=True
    )

    if result["status"] == "FAIL":
        print(json.dumps(result, indent=2))

    return result


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--scope",
        choices=["gold", "core", "all"],
        default="gold"
    )

    args = parser.parse_args()

    started = time.perf_counter()

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    spark = create_spark(
        "M15_FULL_RECONCILIATION"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    fs = StorageFileSystem(spark)

    local_paths = StoragePaths("LOCAL")
    hdfs_paths = StoragePaths("HDFS")

    selected = [

        item for item in DATASETS

        if (
            args.scope == "all"
            or (
                args.scope == "gold"
                and item[0] == "gold"
            )
            or (
                args.scope == "core"
                and item[0] != "gold"
            )
        )

    ]

    results = []

    try:

        for layer, name, grain, rows in selected:

            result = reconcile_dataset(
                spark,
                fs,
                local_paths,
                hdfs_paths,
                "LARGE",
                layer,
                name,
                grain,
                rows
            )

            results.append(result)

    finally:

        spark.stop()

    passed = sum(
        item["status"] == "PASS"
        for item in results
    )

    failed = len(results) - passed

    summary = {
        "module": "M15.13",
        "profile": "LARGE",
        "scope": args.scope,
        "expected_datasets": len(selected),
        "executed_datasets": len(results),
        "passed": passed,
        "failed": failed,
        "absolute_tolerance": ABS_TOLERANCE,
        "relative_tolerance": REL_TOLERANCE,
        "duration_seconds": round(
            time.perf_counter() - started,
            3
        ),
        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "datasets": results,
        "status": (
            "PASS"
            if passed == len(selected)
            and failed == 0
            else "FAIL"
        )
    }

    output = (
        EVIDENCE
        / f"full_reconciliation_{args.scope}_LARGE.json"
    )

    output.write_text(
        json.dumps(
            summary,
            indent=2,
            ensure_ascii=False,
            default=str
        ),
        encoding="utf-8"
    )

    print("\n===== RECONCILIATION SUMMARY =====")
    print("Scope   :", args.scope)
    print("Datasets:", len(results))
    print("Passed  :", passed)
    print("Failed  :", failed)
    print("Evidence:", output)

    if summary["status"] != "PASS":
        raise RuntimeError(
            "Full reconciliation failed"
        )

    print(
        f"M15_13_{args.scope.upper()}_"
        "RECONCILIATION_PASS"
    )


if __name__ == "__main__":
    main()