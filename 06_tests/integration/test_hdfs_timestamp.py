import json
import sys

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(ROOT / "03_src"))

from common.spark_session import create_spark
from storage.storage_paths import StoragePaths
from storage.filesystem import StorageFileSystem


EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"

TIMEZONE = "Asia/Ho_Chi_Minh"


def main():

    spark = create_spark(
        "M15_TIMESTAMP_VALIDATION"
    )

    checks = []
    error = None
    peak = None

    def check(name, condition, detail=""):

        passed = bool(condition)

        checks.append({
            "check": name,
            "status": "PASS" if passed else "FAIL",
            "detail": str(detail)
        })

        print(
            f"[{'PASS' if passed else 'FAIL'}] "
            f"{name}: {detail}"
        )

        if not passed:
            raise AssertionError(name)

    try:

        StorageFileSystem(spark)

        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC"
        )

        paths = StoragePaths("HDFS")

        # 01. Validate Spark session timezone.

        check(
            "SPARK_SESSION_TIMEZONE",
            spark.conf.get(
                "spark.sql.session.timeZone"
            ) == "UTC",
            "UTC"
        )

        # 02. Validate Raw UTC timestamps.

        raw = spark.read.parquet(

            paths.dataset(
                "LARGE",
                "raw",
                "reading.parquet"
            )

        )

        bounds = raw.agg(

            F.date_format(
                F.min("event_time"),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            ).alias("min_utc"),

            F.date_format(
                F.max("event_time"),
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            ).alias("max_utc")

        ).first().asDict()

        check(
            "RAW_MIN_UTC",
            bounds["min_utc"]
            == "2026-09-30T17:00:00Z",
            bounds["min_utc"]
        )

        check(
            "RAW_MAX_UTC",
            bounds["max_utc"]
            == "2026-11-29T16:30:00Z",
            bounds["max_utc"]
        )

        # 03. Validate Bronze local date partitions.

        bronze = spark.read.parquet(

            paths.dataset(
                "LARGE",
                "bronze",
                "reading"
            )

        )

        date_errors = bronze.filter(

            ~F.col("event_date").eqNullSafe(

                F.to_date(

                    F.from_utc_timestamp(
                        "event_time",
                        TIMEZONE
                    )

                )

            )

        ).count()

        check(
            "BRONZE_LOCAL_DATE",
            date_errors == 0,
            f"Errors={date_errors}"
        )

        # 04. Validate Peak Demand timestamps.

        df = spark.read.parquet(

            paths.dataset(
                "LARGE",
                "gold",
                "gold_zone_peak"
            )

        )

        peak_errors = df.filter(

            F.col("peak_time_utc").isNull()

            | F.col("peak_time_local").isNull()

            | ~F.col("peak_time_local").eqNullSafe(

                F.from_utc_timestamp(

                    "peak_time_utc",

                    TIMEZONE

                )

            )

        ).count()

        check(
            "PEAK_TIMESTAMP_CONVERSION",
            peak_errors == 0,
            f"Errors={peak_errors}"
        )

        peak_date_errors = df.filter(

            ~F.col("event_date").eqNullSafe(

                F.to_date("peak_time_local")

            )

        ).count()

        check(
            "PEAK_LOCAL_DATE",
            peak_date_errors == 0,
            f"Errors={peak_date_errors}"
        )

        # 05. Format timestamps inside Spark
        # before collecting them into Python.

        formatted = df.select(

            "zone_id",

            F.col("event_date")
            .cast("string")
            .alias("event_date"),

            F.date_format(
                "peak_time_utc",
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            ).alias("peak_time_utc"),

            F.concat(

                F.date_format(
                    "peak_time_local",
                    "yyyy-MM-dd'T'HH:mm:ss"
                ),

                F.lit("+07:00")

            ).alias("peak_time_local"),

            "peak_demand_kw",

            "meter_coverage"

        ).orderBy(

            F.desc("peak_demand_kw"),

            "zone_id",

            "event_date"

        )

        print("\n===== TOP 5 VERIFIED PEAKS =====")

        formatted.show(5, False)

        peak = formatted.first().asDict()

        check(
            "MAXIMUM_PEAK_VALUE",
            abs(
                peak["peak_demand_kw"]
                - 8177.49286
            ) < 0.000001,
            peak["peak_demand_kw"]
        )

    except Exception as exc:

        error = str(exc)

        raise

    finally:

        spark.stop()

        passed = sum(
            item["status"] == "PASS"
            for item in checks
        )

        failed = len(checks) - passed

        result = {

            "module": "M15.13",

            "test": "Timestamp Validation",

            "profile": "LARGE",

            "storage_timezone": "UTC",

            "business_timezone": TIMEZONE,

            "expected_checks": 7,

            "executed_checks": len(checks),

            "passed": passed,

            "failed": failed,

            "maximum_zone_peak": peak,

            "checks": checks,

            "error": error,

            "checked_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),

            "status": (
                "PASS"
                if error is None
                and passed == 7
                and failed == 0
                else "FAIL"
            )

        }

        EVIDENCE.mkdir(
            parents=True,
            exist_ok=True
        )

        (
            EVIDENCE
            / "timestamp_validation_LARGE.json"
        ).write_text(

            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            ),

            encoding="utf-8"

        )

        print(
            json.dumps(
                result,
                indent=2
            )
        )

    if result["status"] != "PASS":
        raise RuntimeError(
            "Timestamp validation failed"
        )

    print("M15_13_TIMESTAMP_PASS")


if __name__ == "__main__":
    main()