from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4

import hashlib
import json
import sys


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(ROOT / "03_src")
)

from common.spark_session import create_spark

from storage.storage_config import (
    load_storage_config
)

from storage.storage_paths import StoragePaths

from storage.filesystem import StorageFileSystem


EVIDENCE = (
    ROOT
    / "06_tests"
    / "evidence"
    / "M15"
)

EVIDENCE.mkdir(
    parents=True,
    exist_ok=True
)

RESULTS = []


def check(name, condition, detail=""):

    passed = bool(condition)

    RESULTS.append({
        "check": name,
        "status": "PASS" if passed else "FAIL",
        "detail": detail
    })

    status = "PASS" if passed else "FAIL"

    print(f"[{status}] {name}: {detail}")

    if not passed:
        raise AssertionError(name)


def sha256(path):

    digest = hashlib.sha256()

    with Path(path).open("rb") as file:

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def main():

    config = load_storage_config()

    local = StoragePaths("LOCAL")
    hdfs = StoragePaths("HDFS")

    run_id = uuid4().hex[:12]

    local_test = (
        EVIDENCE
        / "storage_test"
        / run_id
    )

    local_test.mkdir(
        parents=True,
        exist_ok=False
    )

    hdfs_test = (
        hdfs.hdfs_uri
        + "/"
        + hdfs.hdfs_root
        + "/tests/storage_abstraction/"
        + run_id
    )

    print("=" * 60)
    print("M15.02 STORAGE ABSTRACTION TEST")
    print("=" * 60)

    spark = None
    error = None

    try:

        # 01. Configuration

        check(
            "CONFIG_MODE",
            config["mode"] == "HDFS",
            config["mode"]
        )

        # 02. LOCAL path

        local_raw = local.dataset(
            "LARGE",
            "raw",
            "reading.parquet"
        )

        expected_local = (
            ROOT
            / "04_data"
            / "LARGE"
            / "raw"
            / "reading.parquet"
        )

        check(
            "LOCAL_PATH",
            Path(local_raw) == expected_local,
            local_raw
        )

        # 03. HDFS path

        hdfs_raw = hdfs.dataset(
            "LARGE",
            "raw",
            "reading.parquet"
        )

        check(
            "HDFS_PATH",
            hdfs_raw == (
                "hdfs://localhost:9000"
                "/smart_energy/raw/LARGE"
                "/reading.parquet"
            ),
            hdfs_raw
        )

        # 04. Serving isolation

        serving_path = Path(
            hdfs.serving(
                "LARGE",
                "gold",
                "gold_daily"
            )
        )

        local_gold = Path(
            local.dataset(
                "LARGE",
                "gold",
                "gold_daily"
            )
        )

        check(
            "SERVING_ISOLATION",
            serving_path != local_gold
            and serving_path.is_relative_to(
                ROOT / "04_data" / "serving_hdfs"
            ),
            str(serving_path)
        )

        # 05. Initialize Spark

        spark = create_spark(
            "M15_STORAGE_ABSTRACTION"
        )

        fs = StorageFileSystem(spark)

        check(
            "HDFS_SCHEME",
            fs.get_scheme(hdfs_test) == "hdfs",
            hdfs_test
        )

        check(
            "LOCAL_SCHEME",
            fs.get_scheme(local_test) == "file",
            str(local_test)
        )

        # 06. Create HDFS directory

        fs.mkdirs(hdfs_test)

        check(
            "HDFS_MKDIR",
            fs.exists(hdfs_test),
            hdfs_test
        )

        # 07. Upload sample file

        source = local_test / "source.txt"

        source.write_bytes(
            b"SMART_ENERGY_M15_STORAGE_TEST\n"
        )

        target = (
            hdfs_test
            + "/uploaded.txt"
        )

        fs.copy_from_local(
            source,
            target
        )

        check(
            "HDFS_UPLOAD",
            fs.exists(target),
            target
        )

        # 08. Source preservation

        check(
            "LOCAL_SOURCE_PRESERVED",
            source.is_file(),
            str(source)
        )

        # 09. Download file

        downloaded = (
            local_test
            / "downloaded.txt"
        )

        fs.copy_to_local(
            target,
            downloaded
        )

        check(
            "HDFS_DOWNLOAD",
            downloaded.is_file(),
            str(downloaded)
        )

        # 10. Content checksum

        check(
            "SHA256_RECONCILIATION",
            sha256(source) == sha256(downloaded),
            sha256(source)
        )

        # 11. Content summary

        summary = fs.content_summary(target)

        check(
            "HDFS_CONTENT_SUMMARY",
            summary["size_bytes"]
            == source.stat().st_size
            and summary["file_count"] == 1,
            str(summary)
        )

        # 12. Overwrite protection

        blocked = False

        try:

            fs.copy_from_local(
                source,
                target
            )

        except FileExistsError:

            blocked = True

        check(
            "HDFS_OVERWRITE_PROTECTION",
            blocked,
            "Existing target must be preserved"
        )

        # 13. Spark Parquet Write/Read

        parquet_path = (
            hdfs_test + "/parquet"
        )

        expected = [(1,), (2,), (3,)]

        df = spark.createDataFrame(
            expected,
            ["event_id"]
        )

        df.coalesce(1).write.mode(
            "errorifexists"
        ).parquet(parquet_path)

        actual = [
            (row.event_id,)
            for row in (
                spark.read
                .parquet(parquet_path)
                .orderBy("event_id")
                .collect()
            )
        ]

        check(
            "SPARK_PARQUET_RECONCILIATION",
            actual == expected,
            f"Rows: {len(actual)}"
        )

        # 14. Replication validation

        files = [
            item
            for item in fs.list_status(
                parquet_path
            )
            if item["name"].endswith(".parquet")
        ]

        check(
            "HDFS_REPLICATION",
            bool(files)
            and all(
                item["replication"] == 1
                for item in files
            ),
            str(files)
        )

        # 15. Verify download protection

        blocked = False

        try:

            fs.copy_to_local(
                target,
                downloaded
            )

        except FileExistsError:

            blocked = True

        check(
            "LOCAL_OVERWRITE_PROTECTION",
            blocked,
            "Existing local file must be preserved"
        )

    except Exception as exc:

        error = str(exc)
        raise

    finally:

        if spark is not None:
            spark.stop()

        passed = sum(
            item["status"] == "PASS"
            for item in RESULTS
        )

        failed = sum(
            item["status"] == "FAIL"
            for item in RESULTS
        )

        status = (
            "PASS"
            if (
                error is None
                and passed == 16
                and failed == 0
            )
            else "FAIL"
        )

        manifest = {
            "module": "M15.02",
            "name": "Storage Abstraction",
            "run_id": run_id,
            "mode": config["mode"],
            "hdfs_uri": hdfs.hdfs_uri,
            "hdfs_test_path": hdfs_test,
            "expected_checks": 16,
            "executed_checks": len(RESULTS),
            "passed": passed,
            "failed": failed,
            "error": error,
            "status": status,
            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "checks": RESULTS
        }

        (
            EVIDENCE
            / "storage_manifest.json"
        ).write_text(
            json.dumps(
                manifest,
                indent=2,
                ensure_ascii=False
            ),
            encoding="utf-8"
        )

        print("=" * 60)
        print(json.dumps(manifest, indent=2))
        print("=" * 60)

        if status == "PASS":

            print(
                "M15_02_STORAGE_ABSTRACTION_PASS"
            )


if __name__ == "__main__":
    main()


