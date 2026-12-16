from pathlib import Path
from datetime import datetime, timezone
from tempfile import TemporaryDirectory
from time import perf_counter

import argparse
import hashlib
import json
import sys


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"


def sha256_file(path):

    digest = hashlib.sha256()

    with Path(path).open("rb") as file:

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def build_inventory(profile, local, hdfs):

    return [

        {
            "name": "raw_reading",
            "source": local.dataset(
                profile, "raw", "reading.parquet"
            ),
            "target": hdfs.dataset(
                profile, "raw", "reading.parquet"
            )
        },

        {
            "name": "meter_master",
            "source": local.dataset(
                profile, "reference", "meter.csv"
            ),
            "target": hdfs.dataset(
                profile, "reference", "meter.csv"
            )
        },

        {
            "name": "tariff_master",
            "source": local.dataset(
                profile, "reference", "tariff.csv"
            ),
            "target": hdfs.dataset(
                profile, "reference", "tariff.csv"
            )
        },

        {
            "name": "ground_truth",
            "source": local.dataset(
                profile,
                "ground_truth",
                "anomaly.parquet"
            ),
            "target": hdfs.dataset(
                profile,
                "ground_truth",
                "anomaly.parquet"
            )
        },

        {
            "name": "generator_manifest",
            "source": str(
                local.local_root
                / profile
                / "manifest.json"
            ),
            "target": hdfs.dataset(
                profile,
                "manifests",
                "generator_manifest.json"
            )
        }

    ]


def migrate_file(fs, item):

    started = perf_counter()

    source = Path(item["source"])
    target = item["target"]

    if not source.is_file():
        raise FileNotFoundError(source)

    local_size = source.stat().st_size
    local_hash = sha256_file(source)

    print("\n" + "=" * 60)
    print("Dataset:", item["name"])
    print("Source :", source)
    print("Target :", target)

    print(
        "Size   :",
        round(local_size / 1024 / 1024, 4),
        "MiB"
    )

    # Never overwrite an existing HDFS file.

    if fs.exists(target):

        action = "VERIFIED_EXISTING"

        print(
            "[INFO] Target exists. "
            "Verifying content."
        )

    else:

        fs.copy_from_local(
            source,
            target
        )

        action = "UPLOADED"

        print("[PASS] HDFS upload")

    # Verify HDFS physical size.

    summary = fs.content_summary(target)

    if summary["size_bytes"] != local_size:

        raise IOError(
            f"Size mismatch: {item['name']}"
        )

    if summary["file_count"] != 1:

        raise IOError(
            f"Expected one file: {target}"
        )

    # Download into a temporary directory
    # and compare actual file content.

    with TemporaryDirectory(
        prefix="smart_energy_migration_"
    ) as tmp:

        downloaded = (
            Path(tmp) / source.name
        )

        fs.copy_to_local(
            target,
            downloaded
        )

        remote_hash = sha256_file(
            downloaded
        )

    if local_hash != remote_hash:

        raise IOError(
            f"SHA256 mismatch: {item['name']}. "
            "Existing HDFS target was preserved."
        )

    # Ensure the source has not changed.

    if (
        not source.is_file()
        or source.stat().st_size != local_size
        or sha256_file(source) != local_hash
    ):

        raise IOError(
            f"Local source changed: {source}"
        )

    elapsed = perf_counter() - started

    result = {

        "dataset": item["name"],

        "source": str(source),

        "target": target,

        "size_bytes": local_size,

        "size_mib": round(
            local_size / 1024 / 1024,
            4
        ),

        "local_sha256": local_hash,

        "hdfs_readback_sha256": remote_hash,

        "checksum_match": True,

        "source_preserved": True,

        "action": action,

        "duration_seconds": round(
            elapsed,
            3
        ),

        "status": "PASS"

    }

    print("[PASS] SHA256 reconciliation")
    print("[PASS] Local source preserved")
    print("Action :", action)

    return result


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        default="LARGE",
        type=str.upper
    )

    args = parser.parse_args()

    profile = args.profile

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    local = StoragePaths("LOCAL")
    hdfs = StoragePaths("HDFS")

    inventory = build_inventory(
        profile,
        local,
        hdfs
    )

    results = []
    error = None
    spark = None

    started = perf_counter()

    print("=" * 60)
    print("M15.03 RAW & REFERENCE MIGRATION")
    print("Profile:", profile)
    print("=" * 60)

    try:

        # Preflight: validate all source files
        # before starting any upload.

        for item in inventory:

            source = Path(item["source"])

            if not source.is_file():
                raise FileNotFoundError(source)

            if source.stat().st_size == 0:

                raise ValueError(
                    f"Empty source: {source}"
                )

        spark = create_spark(
            "M15_RAW_MIGRATION"
        )

        fs = StorageFileSystem(spark)

        if fs.get_scheme(
            inventory[0]["target"]
        ) != "hdfs":

            raise RuntimeError(
                "Target filesystem is not HDFS"
            )

        for item in inventory:

            result = migrate_file(
                fs,
                item
            )

            results.append(result)

    except Exception as exc:

        error = str(exc)
        raise

    finally:

        if spark is not None:
            spark.stop()

        elapsed = perf_counter() - started

        total_bytes = sum(
            item["size_bytes"]
            for item in results
        )

        passed = (
            error is None
            and len(results) == len(inventory)
        )

        manifest = {

            "module": "M15.03",

            "profile": profile,

            "source_storage": "LOCAL",

            "target_storage": "HDFS",

            "hdfs_uri": hdfs.hdfs_uri,

            "expected_files": len(inventory),

            "verified_files": len(results),

            "uploaded_files": sum(
                item["action"] == "UPLOADED"
                for item in results
            ),

            "existing_files_verified": sum(
                item["action"] == "VERIFIED_EXISTING"
                for item in results
            ),

            "total_bytes": total_bytes,

            "total_mib": round(
                total_bytes / 1024 / 1024,
                4
            ),

            "duration_seconds": round(
                elapsed,
                3
            ),

            "status": "PASS" if passed else "FAIL",

            "error": error,

            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),

            "files": results

        }

        output = (
            EVIDENCE
            / f"raw_migration_{profile}.json"
        )

        output.write_text(
            json.dumps(
                manifest,
                indent=2,
                ensure_ascii=False
            ),
            encoding="utf-8"
        )

        print("\n" + "=" * 60)

        print(
            json.dumps(
                manifest,
                indent=2
            )
        )

        if passed:
            print("M15_03_RAW_MIGRATION_PASS")


if __name__ == "__main__":
    main()
    