import hashlib
import json
import math
import sys
import time

from datetime import datetime, timezone
from pathlib import Path

import duckdb


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from storage.storage_paths import StoragePaths


PROFILE = "LARGE"

EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"

EXPECTED_DATASETS = {

    "gold_daily",
    "gold_zone_daily",
    "gold_customer_daily",
    "gold_meter_daily",
    "gold_zone_interval",
    "gold_zone_peak",

    "gold_cost_daily",
    "gold_cost_zone",
    "gold_cost_customer",
    "gold_cost_band",

    "gold_anomaly_daily",
    "gold_anomaly_events",
    "gold_anomaly_metrics"

}


def read_json(path):

    return json.loads(
        path.read_text(
            encoding="utf-8-sig"
        )
    )


def sha256_file(path):

    digest = hashlib.sha256()

    with path.open("rb") as stream:

        for chunk in iter(

            lambda: stream.read(1024 * 1024),

            b""

        ):

            digest.update(chunk)

    return digest.hexdigest()


def close_enough(a, b, abs_tol=0.01, rel_tol=1e-9):

    return (

        a is not None

        and b is not None

        and math.isclose(

            float(a),

            float(b),

            abs_tol=abs_tol,

            rel_tol=rel_tol

        )

    )


def main():

    started = time.perf_counter()

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    output_path = (
        EVIDENCE
        / "serving_integration_LARGE.json"
    )

    checks = []

    error = None

    con = None

    serving = None

    snapshot_id = None

    expected_checks = 43

    def check(name, condition, detail=""):

        passed = bool(condition)

        status = "PASS" if passed else "FAIL"

        checks.append({

            "check": name,

            "status": status,

            "detail": str(detail)

        })

        print(

            f"[{status}] {name}: {detail}",

            flush=True

        )

        if not passed:

            raise AssertionError(name)

    try:

        paths = StoragePaths("HDFS")

        serving = paths.serving_root / PROFILE

        gold = serving / "gold"

        manifests = serving / "manifests"

        print("=" * 60)
        print("M15.11 DUCKDB SERVING INTEGRATION")
        print("=" * 60)

        print("Profile :", PROFILE)
        print("Serving :", serving)
        print("DuckDB  :", duckdb.__version__)

        # =================================================
        # 01. LOAD ACCEPTED MANIFESTS
        # =================================================

        manifest = read_json(

            manifests / "serving_manifest.json"

        )

        aggregation = read_json(

            manifests / "aggregation_manifest.json"

        )

        cost_manifest = read_json(

            manifests / "cost_manifest.json"

        )

        anomaly = read_json(

            manifests / "anomaly_manifest.json"

        )

        snapshot_id = manifest["run_id"]

        check(

            "SERVING_MANIFEST",

            manifest["status"] == "PASS"

            and manifest["profile"] == PROFILE

            and manifest["source_storage"] == "HDFS"

            and manifest["checksum_match"] is True

            and manifest["schema_match"] is True

            and all(

                item["status"] == "PASS"

                for item in [

                    aggregation,

                    cost_manifest,

                    anomaly

                ]

            ),

            snapshot_id

        )

        # =================================================
        # 02. DATASET INVENTORY
        # =================================================

        actual_datasets = {

            item["dataset"]

            for item in manifest["datasets"]

        }

        physical_datasets = {

            folder.name

            for folder in gold.iterdir()

            if folder.is_dir()

        }

        check(

            "DATASET_COUNT",

            len(manifest["datasets"]) == 13

            and manifest["dataset_count"] == 13

            and actual_datasets == EXPECTED_DATASETS

            and physical_datasets == EXPECTED_DATASETS,

            "13/13 Gold datasets"

        )

        expected_checks = (

            2

            + manifest["total_parquet_files"]

            + manifest["dataset_count"]

            + 7

        )

        # =================================================
        # 03. INITIALIZE DUCKDB
        # =================================================

        con = duckdb.connect(":memory:")

        con.execute(

            "SET TimeZone = 'UTC'"

        )

        def query(dataset, sql):

            if dataset not in EXPECTED_DATASETS:

                raise ValueError(

                    f"Unknown dataset: {dataset}"

                )

            pattern = (

                gold

                / dataset

                / "*.parquet"

            ).as_posix()

            return con.execute(

                sql.replace(

                    "DATASET",

                    "read_parquet(?)"

                ),

                [pattern]

            ).fetchone()[0]

        total_rows = 0

        total_files = 0

        # =================================================
        # 04. VERIFY FILE CHECKSUMS AND DUCKDB READBACK
        # =================================================

        for item in manifest["datasets"]:

            name = item["dataset"]

            folder = gold / name

            print(

                f"\n===== {name.upper()} ====="

            )

            expected_files = {

                file["filename"]

                for file in item["files"]

            }

            actual_files = {

                file.name

                for file in folder.glob("*.parquet")

            }

            if expected_files != actual_files:

                raise AssertionError(

                    f"File inventory mismatch: {name}"

                )

            for file in item["files"]:

                local_file = (

                    folder

                    / file["filename"]

                )

                actual_hash = sha256_file(

                    local_file

                )

                check(

                    f"{name}/{local_file.name}_SHA256",

                    actual_hash == file["sha256"]

                    and local_file.stat().st_size

                        == file["size_bytes"],

                    "Checksum and file size verified"

                )

                total_files += 1

            rows = query(

                name,

                "SELECT COUNT(*) FROM DATASET"

            )

            check(

                f"{name}_DUCKDB_ROWS",

                rows == item["hdfs_rows"]

                and rows == item["serving_rows"],

                rows

            )

            total_rows += rows

        # =================================================
        # 05. TOTAL GOLD RECONCILIATION
        # =================================================

        check(

            "TOTAL_GOLD_ROWS",

            total_rows == manifest["total_rows"]

            and total_rows == 390800

            and total_files

                == manifest["total_parquet_files"],

            f"Rows={total_rows}, Files={total_files}"

        )

        # =================================================
        # 06. BUSINESS ANALYTICS
        # =================================================

        energy = query(

            "gold_daily",

            """
            SELECT SUM(total_consumption_kwh)
            FROM DATASET
            """

        )

        check(

            "TOTAL_CONSUMPTION",

            close_enough(

                energy,

                aggregation["total_consumption_kwh"]

            ),

            energy

        )

        # =================================================
        # 07. COST ANALYTICS
        # =================================================

        estimated_cost = query(

            "gold_cost_daily",

            """
            SELECT SUM(estimated_cost_vnd)
            FROM DATASET
            """

        )

        check(

            "TOTAL_ESTIMATED_COST",

            close_enough(

                estimated_cost,

                cost_manifest[
                    "total_estimated_cost_vnd"
                ],

                abs_tol=1.0,

                rel_tol=0

            ),

            estimated_cost

        )

        # =================================================
        # 08. PEAK DEMAND ANALYTICS
        # =================================================

        peak = query(

            "gold_zone_peak",

            """
            SELECT MAX(peak_demand_kw)
            FROM DATASET
            """

        )

        expected_peak = aggregation[

            "maximum_zone_peak"

        ]["peak_demand_kw"]

        check(

            "MAXIMUM_ZONE_PEAK",

            close_enough(

                peak,

                expected_peak,

                abs_tol=0.001

            ),

            peak

        )

        # =================================================
        # 09. ANOMALY EVENTS
        # =================================================

        events = query(

            "gold_anomaly_events",

            "SELECT COUNT(*) FROM DATASET"

        )

        check(

            "ANOMALY_EVENTS",

            events == anomaly[

                "gold_datasets"

            ]["gold_anomaly_events"],

            events

        )

        # =================================================
        # 10. CAPACITY ALERTS
        # =================================================

        alerts = query(

            "gold_anomaly_daily",

            """
            SELECT SUM(capacity_alerts)
            FROM DATASET
            """

        )

        check(

            "CAPACITY_ALERTS",

            alerts == anomaly["capacity_alerts"],

            alerts

        )

        # =================================================
        # 11. DETECTOR EVALUATION
        # =================================================

        precision = query(

            "gold_anomaly_metrics",

            """
            SELECT precision
            FROM DATASET
            WHERE detector = 'CAPACITY_SPIKE'
            """

        )

        capacity_metric = next(

            item

            for item in anomaly["evaluation"]

            if item["detector"] == "CAPACITY_SPIKE"

        )

        check(

            "CAPACITY_PRECISION",

            close_enough(

                precision,

                capacity_metric["precision"],

                abs_tol=1e-12,

                rel_tol=0

            ),

            precision

        )

    except Exception as exc:

        error = str(exc)

        print(

            f"\n[ERROR] {error}",

            flush=True

        )

    finally:

        if con is not None:

            con.close()

    # =====================================================
    # 12. ACCEPTANCE MANIFEST
    # =====================================================

    passed = sum(

        item["status"] == "PASS"

        for item in checks

    )

    failed = sum(

        item["status"] == "FAIL"

        for item in checks

    )

    status = (

        "PASS"

        if (

            error is None

            and failed == 0

            and passed == expected_checks

            and len(checks) == expected_checks

        )

        else "FAIL"

    )

    result = {

        "module": "M15.11",

        "test": "DuckDB Serving Integration",

        "profile": PROFILE,

        "source_storage": "HDFS",

        "query_storage": "LOCAL_SERVING",

        "serving_root": str(serving),

        "serving_run_id": snapshot_id,

        "duckdb_version": duckdb.__version__,

        "expected_checks": expected_checks,

        "executed_checks": len(checks),

        "passed": passed,

        "failed": failed,

        "error": error,

        "checks": checks,

        "duration_seconds": round(

            time.perf_counter() - started,

            3

        ),

        "checked_at_utc": datetime.now(

            timezone.utc

        ).isoformat(),

        "status": status

    }

    temporary = output_path.with_suffix(

        ".json.tmp"

    )

    temporary.write_text(

        json.dumps(

            result,

            indent=2,

            ensure_ascii=False,

            default=str

        ),

        encoding="utf-8"

    )

    temporary.replace(output_path)

    print("\n" + "=" * 60)

    print("DUCKDB SERVING TEST SUMMARY")

    print("=" * 60)

    print("Expected :", expected_checks)

    print("Executed :", len(checks))

    print("Passed   :", passed)

    print("Failed   :", failed)

    print("Status   :", status)

    print("Evidence :", output_path)

    if status != "PASS":

        raise RuntimeError(

            f"DuckDB serving acceptance failed: {error}"

        )

    print("M15_11_DUCKDB_SERVING_PASS")


if __name__ == "__main__":

    main()