import argparse
import hashlib
import json
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"


DATASETS = {
    "gold_daily": (60, 11),
    "gold_zone_daily": (600, 12),
    "gold_customer_daily": (180, 12),
    "gold_meter_daily": (120000, 13),
    "gold_zone_interval": (28800, 11),
    "gold_zone_peak": (600, 9),

    "gold_cost_daily": (60, 4),
    "gold_cost_zone": (600, 5),
    "gold_cost_customer": (180, 5),
    "gold_cost_band": (540, 6),

    "gold_anomaly_daily": (1800, 10),
    "gold_anomaly_events": (237376, 38),
    "gold_anomaly_metrics": (4, 9)
}


MANIFESTS = {
    "aggregation": "aggregation_manifest.json",
    "cost": "cost_manifest.json",
    "anomaly": "anomaly_manifest.json"
}


def sha256_file(path):

    digest = hashlib.sha256()

    with Path(path).open("rb") as file:

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def save_json(path, data):

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    tmp = path.with_suffix(
        path.suffix + ".tmp"
    )

    tmp.write_text(
        json.dumps(
            data,
            indent=2,
            ensure_ascii=False,
            default=str
        ),
        encoding="utf-8"
    )

    tmp.replace(path)


def export_file(fs, source, target):

    # Download directly from HDFS.

    fs.copy_to_local(
        source,
        target
    )

    # Independent readback of the HDFS file.

    verify_path = target.with_name(
        target.name + ".verify"
    )

    try:

        fs.copy_to_local(
            source,
            verify_path
        )

        local_hash = sha256_file(target)
        hdfs_hash = sha256_file(verify_path)

        if local_hash != hdfs_hash:
            raise IOError(
                f"SHA256 mismatch: {source}"
            )

        summary = fs.content_summary(source)

        if target.stat().st_size != summary["size_bytes"]:
            raise IOError(
                f"File size mismatch: {source}"
            )

        return {
            "filename": target.name,
            "source": source,
            "size_bytes": target.stat().st_size,
            "sha256": local_hash,
            "checksum_match": True
        }

    finally:

        if verify_path.exists():
            verify_path.unlink()


def export_dataset(
    spark,
    fs,
    paths,
    profile,
    name,
    expected,
    staging_gold
):

    started = time.perf_counter()

    source = paths.dataset(
        profile,
        "gold",
        name
    )

    target = staging_gold / name

    print("\n" + "=" * 60)
    print("Dataset:", name)
    print("HDFS   :", source)
    print("Serving:", target)

    if fs.get_scheme(source) != "hdfs":
        raise RuntimeError(
            f"Source is not HDFS: {source}"
        )

    if not fs.exists(source + "/_SUCCESS"):
        raise RuntimeError(
            f"Missing success marker: {source}"
        )

    target.mkdir(
        parents=True,
        exist_ok=False
    )

    # Read source directly from HDFS.

    hdfs_df = spark.read.parquet(source)

    hdfs_rows = hdfs_df.count()
    hdfs_columns = len(hdfs_df.columns)

    expected_rows, expected_columns = expected

    if hdfs_rows != expected_rows:
        raise AssertionError(
            f"{name}: unexpected HDFS row count"
        )

    if hdfs_columns != expected_columns:
        raise AssertionError(
            f"{name}: unexpected schema column count"
        )

    # Gold datasets are unpartitioned in V1.1.

    entries = fs.list_status(source)

    directories = [
        item for item in entries
        if item["is_directory"]
    ]

    if directories:
        raise RuntimeError(
            f"Unexpected nested directories: {source}"
        )

    parquet_files = [
        item for item in entries
        if (
            not item["is_directory"]
            and item["name"].endswith(".parquet")
        )
    ]

    if not parquet_files:
        raise FileNotFoundError(
            f"No Parquet files: {source}"
        )

    exported = []

    for item in parquet_files:

        if item["replication"] != 1:
            raise AssertionError(
                f"Unexpected replication: {item['path']}"
            )

        result = export_file(
            fs,
            item["path"],
            target / item["name"]
        )

        exported.append(result)

    # Validate local Parquet metadata.

    local_rows = 0

    for file in target.glob("*.parquet"):

        metadata = pq.ParquetFile(file)

        local_rows += metadata.metadata.num_rows

        if metadata.metadata.num_columns != expected_columns:
            raise AssertionError(
                f"Local schema column mismatch: {file}"
            )

    if local_rows != hdfs_rows:
        raise AssertionError(
            f"Local/HDFS row count mismatch: {name}"
        )

    # Read the local serving dataset through Spark.

    local_df = spark.read.parquet(
        target.resolve().as_uri()
    )

    if local_df.schema != hdfs_df.schema:
        raise AssertionError(
            f"Schema mismatch: {name}"
        )

    if local_df.count() != hdfs_rows:
        raise AssertionError(
            f"Spark local readback mismatch: {name}"
        )

    # Since all Parquet files were copied and
    # verified byte-for-byte, no transformation
    # is performed during export.

    total_bytes = sum(
        item["size_bytes"]
        for item in exported
    )

    result = {
        "dataset": name,
        "hdfs_path": source,
        "hdfs_rows": hdfs_rows,
        "serving_rows": local_rows,
        "columns": hdfs_columns,
        "parquet_files": len(exported),
        "size_bytes": total_bytes,
        "size_mib": round(
            total_bytes / 1024 / 1024,
            4
        ),
        "schema_match": True,
        "checksum_match": True,
        "files": exported,
        "duration_seconds": round(
            time.perf_counter() - started,
            3
        ),
        "status": "PASS"
    }

    print(
        f"[PASS] {name}: "
        f"{local_rows:,} rows, "
        f"{len(exported)} files"
    )

    return result


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        default="LARGE",
        choices=["LARGE"]
    )

    args = parser.parse_args()

    profile = args.profile
    run_id = uuid.uuid4().hex

    started = time.perf_counter()

    paths = StoragePaths("HDFS")

    serving_root = (
        paths.serving_root / profile
    )

    staging = (
        paths.serving_root
        / f".staging_{profile}_{run_id}"
    )

    staging_gold = staging / "gold"
    staging_manifests = staging / "manifests"

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    run_manifest = (
        EVIDENCE
        / f"serving_export_{profile}_{run_id}.json"
    )

    latest_manifest = (
        EVIDENCE
        / f"serving_export_{profile}.json"
    )

    spark = None

    results = []
    manifest_results = []

    summary = {
        "module": "M15.11",
        "profile": profile,
        "run_id": run_id,
        "source_storage": "HDFS",
        "target_storage": "LOCAL_SERVING",
        "serving_root": str(serving_root),
        "status": "RUNNING"
    }

    try:

        # Do not replace an existing serving snapshot.

        if serving_root.exists():
            raise FileExistsError(
                f"Serving snapshot already exists: "
                f"{serving_root}"
            )

        # Check the three accepted pipeline manifests
        # before copying any datasets.

        accepted = {}

        for module in MANIFESTS:

            path = (
                EVIDENCE
                / f"{module}_hdfs_{profile}.json"
            )

            data = json.loads(
                path.read_text(
                    encoding="utf-8-sig"
                )
            )

            if data["status"] != "PASS":
                raise RuntimeError(
                    f"Upstream not accepted: {module}"
                )

            if data["profile"] != profile:
                raise RuntimeError(
                    f"Profile mismatch: {module}"
                )

            accepted[module] = data

        staging_gold.mkdir(
            parents=True,
            exist_ok=False
        )

        staging_manifests.mkdir()

        spark = create_spark(
            "M15_GOLD_SERVING_EXPORT"
        )

        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC"
        )

        fs = StorageFileSystem(spark)

        print("=" * 60)
        print("M15.11 GOLD SERVING EXPORT")
        print("=" * 60)

        print("Profile:", profile)
        print("Run ID :", run_id)

        # 01. Export all 13 Gold datasets.

        for name, expected in DATASETS.items():

            result = export_dataset(
                spark,
                fs,
                paths,
                profile,
                name,
                expected,
                staging_gold
            )

            results.append(result)

        # 02. Export original HDFS manifests.

        for module, filename in MANIFESTS.items():

            source = accepted[module][
                "hdfs_manifest_path"
            ]

            if fs.get_scheme(source) != "hdfs":
                raise RuntimeError(
                    "Manifest is not stored in HDFS"
                )

            target = (
                staging_manifests / filename
            )

            evidence = export_file(
                fs,
                source,
                target
            )

            manifest = json.loads(
                target.read_text(
                    encoding="utf-8-sig"
                )
            )

            if (
                manifest["status"] != "PASS"
                or manifest["batch_id"]
                != accepted[module]["batch_id"]
            ):
                raise RuntimeError(
                    f"Upstream manifest mismatch: {module}"
                )

            manifest_results.append(evidence)

        # 03. Reconcile total Gold inventory.

        total_rows = sum(
            item["serving_rows"]
            for item in results
        )

        total_bytes = sum(
            item["size_bytes"]
            for item in results
        )

        total_files = sum(
            item["parquet_files"]
            for item in results
        )

        if len(results) != 13:
            raise AssertionError(
                "Gold dataset count mismatch"
            )

        if total_rows != 390800:
            raise AssertionError(
                "Gold row count mismatch"
            )

        summary.update({
            "dataset_count": len(results),
            "total_rows": total_rows,
            "total_parquet_files": total_files,
            "total_bytes": total_bytes,
            "total_mib": round(
                total_bytes / 1024 / 1024,
                4
            ),
            "upstream_manifests": manifest_results,
            "datasets": results,
            "checksum_match": True,
            "schema_match": True,
            "duration_seconds": round(
                time.perf_counter() - started,
                3
            ),
            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "status": "PASS"
        })

        save_json(
            staging_manifests / "serving_manifest.json",
            summary
        )

        # 04. Publish the completed snapshot.
        # Staging and final folder share a volume.

        staging.rename(serving_root)

        save_json(run_manifest, summary)
        save_json(latest_manifest, summary)

        print("\n===== SERVING EXPORT SUMMARY =====")

        print(
            json.dumps(
                summary,
                indent=2,
                ensure_ascii=False
            )
        )

        print("M15_11_GOLD_SERVING_EXPORT_PASS")

    except Exception as exc:

        summary.update({
            "status": "FAIL",
            "error": str(exc),
            "completed_datasets": len(results),
            "staging_path": str(staging),
            "datasets": results,
            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat()
        })

        save_json(run_manifest, summary)

        # Preserve incomplete staging for inspection.
        # Never delete an accepted snapshot.

        raise

    finally:

        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()