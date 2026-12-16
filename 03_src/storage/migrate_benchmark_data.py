import hashlib
import json
import sys
import time

from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M16"

PROFILES = {
    "SMALL": ROOT / "04_data" / "SMALL",
    "MEDIUM": ROOT / "04_data" / "MEDIUM",
    "LARGE": ROOT / "04_data" / "_benchmark" / "LARGE"
}

FILES = [
    "raw/reading.parquet",
    "reference/meter.csv",
    "reference/tariff.csv",
    "ground_truth/anomaly.parquet",
    "manifest.json"
]


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def sha256(path):

    digest = hashlib.sha256()

    with path.open("rb") as stream:
        for chunk in iter(
            lambda: stream.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def main():

    started = time.perf_counter()

    accepted = read_json(

        EVIDENCE / "generator_validation_summary.json"

    )

    if (
        accepted["status"] != "PASS"
        or accepted["passed_profiles"] != 3
    ):
        raise RuntimeError(
            "Generator validation incomplete"
        )

    paths = StoragePaths("HDFS")

    base = (
        f"{paths.hdfs_uri}"
        f"/{paths.hdfs_root.strip('/')}"
        "/benchmarks/generator_v2"
    )

    spark = create_spark(
        "M16_BENCHMARK_MIGRATION"
    )

    fs = StorageFileSystem(spark)

    results = []
    error = None

    try:

        for profile, folder in PROFILES.items():

            validation = read_json(

                EVIDENCE /
                f"generator_validation_{profile}.json"

            )

            manifest = read_json(
                folder / "manifest.json"
            )

            if (
                validation["status"] != "PASS"
                or validation["generator_run_id"]
                != manifest["run_id"]
            ):
                raise RuntimeError(
                    f"Invalid source lineage: {profile}"
                )

            known_hashes = {

                item["relative_path"]: item["sha256"]

                for item in validation["source_files"]

            }

            for relative in FILES:

                source = folder / relative

                target = f"{base}/{profile}/{relative}"

                source_hash = sha256(source)

                if (
                    relative != "manifest.json"
                    and source_hash != known_hashes[relative]
                ):
                    raise RuntimeError(
                        f"Source changed: {source}"
                    )

                if fs.exists(target):

                    action = "EXISTING_VERIFIED"

                else:

                    fs.copy_from_local(
                        source,
                        target
                    )

                    action = "UPLOADED"

                if fs.get_scheme(target) != "hdfs":

                    raise RuntimeError(
                        f"Invalid target scheme: {target}"
                    )

                with TemporaryDirectory() as temporary:

                    copied = (
                        Path(temporary) / source.name
                    )

                    fs.copy_to_local(
                        target,
                        copied
                    )

                    copied_hash = sha256(copied)

                    if source_hash != copied_hash:

                        raise IOError(
                            f"Checksum mismatch: {target}"
                        )

                    if (
                        copied.stat().st_size
                        != source.stat().st_size
                    ):
                        raise IOError(
                            f"Size mismatch: {target}"
                        )

                results.append({

                    "profile": profile,

                    "relative_path": relative,

                    "source": str(source),

                    "target": target,

                    "size_bytes": source.stat().st_size,

                    "sha256": source_hash,

                    "action": action,

                    "checksum_match": True,

                    "status": "PASS"

                })

                print(
                    f"[PASS] {profile}/{relative} "
                    f"- {action}",
                    flush=True
                )

            # Read Parquet directly from HDFS.

            target_reading = (

                f"{base}/{profile}/raw/reading.parquet"

            )

            target_truth = (

                f"{base}/{profile}/ground_truth/anomaly.parquet"

            )

            df = spark.read.parquet(target_reading)

            actual_rows = df.count()

            actual_truth = spark.read.parquet(
                target_truth
            ).count()

            if (
                actual_rows != validation["raw_rows"]
                or actual_truth != validation["ground_truth_rows"]
            ):
                raise AssertionError(
                    f"HDFS row mismatch: {profile}"
                )

            print(
                f"[PASS] {profile} HDFS readback: "
                f"{actual_rows:,} readings, "
                f"{actual_truth:,} ground truth",
                flush=True
            )

    except Exception as exc:

        error = str(exc)

    finally:

        spark.stop()

    total_bytes = sum(
        item["size_bytes"]
        for item in results
    )

    summary = {

        "module": "M16.06",

        "source_storage": "LOCAL",

        "target_storage": "HDFS",

        "hdfs_root": base,

        "expected_profiles": 3,

        "expected_files": 15,

        "verified_files": len(results),

        "total_bytes": total_bytes,

        "total_mib": round(
            total_bytes / 1024**2,
            4
        ),

        "error": error,

        "files": results,

        "duration_seconds": round(
            time.perf_counter() - started,
            3
        ),

        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "status": (
            "PASS"
            if error is None
            and len(results) == 15
            else "FAIL"
        )

    }

    output = (
        EVIDENCE / "benchmark_migration_manifest.json"
    )

    output.write_text(

        json.dumps(
            summary,
            indent=2,
            ensure_ascii=False
        ),

        encoding="utf-8"

    )

    print(
        json.dumps(summary, indent=2)
    )

    if summary["status"] != "PASS":

        raise RuntimeError(
            f"Benchmark migration failed: {error}"
        )

    print("M16_06_HDFS_BENCHMARK_MIGRATION_PASS")


if __name__ == "__main__":
    main()