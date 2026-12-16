import argparse
import json
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark

from batch.bronze_ingestion import validate_schema

from storage.storage_paths import StoragePaths

from storage.filesystem import StorageFileSystem


EVIDENCE = (
    ROOT
    / "06_tests"
    / "evidence"
    / "M15"
)


def read_hdfs_json(spark, path):

    rows = spark.read.text(
        path,
        wholetext=True
    ).collect()

    if len(rows) != 1:
        raise ValueError(
            f"Expected one JSON file: {path}"
        )

    return json.loads(
        rows[0]["value"]
    )


def check(name, condition, detail=""):

    if not condition:

        print(f"[FAIL] {name}: {detail}")

        raise AssertionError(name)

    print(f"[PASS] {name}: {detail}")


def ingest_bronze_hdfs(profile):

    started = time.perf_counter()

    batch_id = str(uuid.uuid4())

    loaded_at = datetime.now(timezone.utc)

    paths = StoragePaths("HDFS")

    raw_path = paths.dataset(
        profile,
        "raw",
        "reading.parquet"
    )

    bronze_path = paths.dataset(
        profile,
        "bronze",
        "reading"
    )

    generator_manifest_path = paths.dataset(
        profile,
        "manifests",
        "generator_manifest.json"
    )

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    evidence_path = (
        EVIDENCE
        / f"bronze_hdfs_{profile}_{batch_id}.json"
    )

    latest_evidence = (
        EVIDENCE
        / f"bronze_hdfs_{profile}.json"
    )

    spark = None

    result = {
        "module": "M15.05",
        "legacy_module": "M04",
        "profile": profile,
        "storage_mode": "HDFS",
        "batch_id": batch_id,
        "source_path": raw_path,
        "target_path": bronze_path,
        "status": "RUNNING"
    }

    try:

        init_started = time.perf_counter()

        spark = create_spark(
            f"M15_BRONZE_HDFS_{profile}"
        )

        fs = StorageFileSystem(spark)

        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC"
        )

        result["initialization_seconds"] = round(
            time.perf_counter() - init_started,
            3
        )

        processing_started = time.perf_counter()

        print("=" * 60)
        print("M15.05 BRONZE HDFS INGESTION")
        print("=" * 60)

        print("Profile :", profile)
        print("Batch ID:", batch_id)
        print("Source  :", raw_path)
        print("Target  :", bronze_path)

        # 01. Storage preflight

        check(
            "HDFS_SOURCE_SCHEME",
            fs.get_scheme(raw_path) == "hdfs",
            raw_path
        )

        check(
            "HDFS_TARGET_SCHEME",
            fs.get_scheme(bronze_path) == "hdfs",
            bronze_path
        )

        check(
            "RAW_EXISTS",
            fs.exists(raw_path),
            raw_path
        )

        check(
            "GENERATOR_MANIFEST_EXISTS",
            fs.exists(generator_manifest_path),
            generator_manifest_path
        )

        # Protect existing HDFS output.

        if fs.exists(bronze_path):

            raise FileExistsError(
                "Bronze output already exists. "
                f"Review before rerunning: {bronze_path}"
            )

        # 02. Read generator manifest from HDFS

        generator = read_hdfs_json(
            spark,
            generator_manifest_path
        )

        expected_rows = int(
            generator["raw_rows"]
        )

        expected_unique = int(
            generator["expected_unique_readings"]
        )

        expected_meters = int(
            generator["meters"]
        )

        expected_days = int(
            generator["days"]
        )

        expected_duplicates = int(
            generator["anomalies"]["DUPLICATE"]
        )

        # 03. Read Raw directly from HDFS

        raw = spark.read.parquet(raw_path)

        validate_schema(raw)

        source_rows = raw.count()

        check(
            "SOURCE_ROW_COUNT",
            source_rows == expected_rows,
            str(source_rows)
        )

        input_partitions = (
            raw.rdd.getNumPartitions()
        )

        # Use formatted UTC values rather than
        # naive Python datetime representations.

        time_bounds = raw.agg(

            F.date_format(
                F.min("event_time"),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            ).alias("min_event_time_utc"),

            F.date_format(
                F.max("event_time"),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            ).alias("max_event_time_utc")

        ).first().asDict()

        print(
            "UTC time bounds:",
            time_bounds
        )

        # 04. Transform Raw into Bronze

        bronze = (

            raw

            .withColumn(
                "source_file",
                F.input_file_name()
            )

            .withColumn(
                "bronze_loaded_at",
                F.lit(
                    loaded_at.isoformat()
                ).cast("timestamp")
            )

            .withColumn(
                "batch_id",
                F.lit(batch_id)
            )

            .withColumn(
                "profile_name",
                F.lit(profile)
            )

            .withColumn(

                "event_date",

                F.to_date(

                    F.from_utc_timestamp(

                        F.col("event_time"),

                        "Asia/Ho_Chi_Minh"

                    )

                )

            )

        )

        print("\n===== BRONZE SCHEMA =====")

        bronze.printSchema()

        # 05. Write directly to HDFS

        write_started = time.perf_counter()

        (

            bronze

            .repartition(
                16,
                "event_date"
            )

            .write

            .mode("errorifexists")

            .partitionBy("event_date")

            .parquet(bronze_path)

        )

        write_seconds = (
            time.perf_counter()
            - write_started
        )

        print("[PASS] HDFS Bronze write")

        # 06. Read back from HDFS

        restored = spark.read.parquet(
            bronze_path
        )

        stats = restored.agg(

            F.count("*").alias("rows"),

            F.countDistinct(
                "event_id"
            ).alias("unique_events"),

            F.countDistinct(
                "meter_id"
            ).alias("meters"),

            F.countDistinct(
                "event_date"
            ).alias("days"),

            F.countDistinct(
                "batch_id"
            ).alias("batches"),

            F.min(
                "event_date"
            ).alias("min_event_date"),

            F.max(
                "event_date"
            ).alias("max_event_date"),

            F.sum(

                F.when(

                    F.col("source_file")
                    .startswith("hdfs://"),

                    1

                ).otherwise(0)

            ).alias("hdfs_source_rows")

        ).first()

        target_rows = stats["rows"]

        duplicate_rows = (
            target_rows
            - stats["unique_events"]
        )

        # 07. Validate Bronze

        check(
            "TARGET_ROW_COUNT",
            target_rows == source_rows,
            str(target_rows)
        )

        check(
            "UNIQUE_EVENTS",
            stats["unique_events"]
            == expected_unique,
            str(stats["unique_events"])
        )

        check(
            "DUPLICATE_PRESERVATION",
            duplicate_rows == expected_duplicates,
            str(duplicate_rows)
        )

        check(
            "METER_COUNT",
            stats["meters"] == expected_meters,
            str(stats["meters"])
        )

        check(
            "DATE_PARTITIONS",
            stats["days"] == expected_days,
            str(stats["days"])
        )

        check(
            "BATCH_COUNT",
            stats["batches"] == 1,
            str(stats["batches"])
        )

        check(
            "BRONZE_COLUMN_COUNT",
            len(restored.columns) == 10,
            str(len(restored.columns))
        )

        check(
            "HDFS_DATA_LINEAGE",
            stats["hdfs_source_rows"] == source_rows,
            str(stats["hdfs_source_rows"])
        )

        # 08. Physical partition inventory

        partitions = [

            item

            for item in fs.list_status(
                bronze_path
            )

            if (
                item["is_directory"]

                and item["name"].startswith(
                    "event_date="
                )
            )

        ]

        check(
            "PHYSICAL_PARTITION_COUNT",
            len(partitions) == expected_days,
            str(len(partitions))
        )

        parquet_files = []

        for partition in partitions:

            parquet_files.extend([

                item

                for item in fs.list_status(
                    partition["path"]
                )

                if item["name"].endswith(
                    ".parquet"
                )

            ])

        check(

            "HDFS_PARQUET_FILES",

            len(parquet_files) > 0,

            str(len(parquet_files))

        )

        check(

            "HDFS_REPLICATION",

            all(

                item["replication"] == 1

                for item in parquet_files

            ),

            "Replication factor = 1"

        )

        storage = fs.content_summary(
            bronze_path
        )

        # 09. Performance metrics

        processing_seconds = (
            time.perf_counter()
            - processing_started
        )

        elapsed = (
            time.perf_counter()
            - started
        )

        result.update({

            "filesystem": "hdfs",

            "source_rows": source_rows,

            "target_rows": target_rows,

            "unique_events": (
                stats["unique_events"]
            ),

            "duplicate_rows": duplicate_rows,

            "meters": stats["meters"],

            "date_partitions": stats["days"],

            "physical_date_partitions": len(
                partitions
            ),

            "parquet_file_count": len(
                parquet_files
            ),

            "input_partitions": input_partitions,

            "readback_partitions": (
                restored.rdd.getNumPartitions()
            ),

            "min_event_date": str(
                stats["min_event_date"]
            ),

            "max_event_date": str(
                stats["max_event_date"]
            ),

            **time_bounds,

            "hdfs_source_rows": (
                stats["hdfs_source_rows"]
            ),

            "storage": storage,

            "replication": 1,

            "write_seconds": round(
                write_seconds,
                3
            ),

            "processing_seconds": round(
                processing_seconds,
                3
            ),

            "duration_seconds": round(
                elapsed,
                3
            ),

            "rows_per_second": round(

                target_rows
                / max(
                    processing_seconds,
                    0.001
                ),

                2

            ),

            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat()

        })

        # 10. Publish HDFS manifest

        result["status"] = "PASS"

        evidence_path.write_text(

            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            ),

            encoding="utf-8"

        )

        hdfs_manifest = paths.dataset(

            profile,

            "manifests",

            f"bronze_{batch_id}.json"

        )

        fs.copy_from_local(

            evidence_path,

            hdfs_manifest

        )

        # Publish latest local pointer
        # only after HDFS manifest succeeds.

        result["hdfs_manifest_path"] = (
            hdfs_manifest
        )

        latest_evidence.write_text(

            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            ),

            encoding="utf-8"

        )

        print("\n===== BRONZE HDFS SUMMARY =====")

        print(
            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            )
        )

        print(
            "M15_05_BRONZE_HDFS_PASS"
        )

    except Exception as exc:

        result["status"] = "FAIL"
        result["error"] = str(exc)

        result["duration_seconds"] = round(
            time.perf_counter() - started,
            3
        )

        result["checked_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        # Preserve failed attempt evidence.

        evidence_path.write_text(
            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            ),
            encoding="utf-8"
        )

        # Do not overwrite the last successful manifest.

        raise

    finally:

        if spark is not None:

            spark.stop()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(

        "--profile",

        default="LARGE",

        type=str.upper,

        choices=[
            "DEV",
            "TEST",
            "S",
            "M",
            "LARGE"
        ]

    )

    args = parser.parse_args()

    ingest_bronze_hdfs(
        args.profile
    )