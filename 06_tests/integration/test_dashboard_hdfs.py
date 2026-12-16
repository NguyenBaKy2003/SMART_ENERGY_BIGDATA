import json
import sys
import time

from datetime import datetime, timezone
from pathlib import Path

from streamlit.testing.v1 import AppTest


ROOT = Path(__file__).resolve().parents[2]

DASHBOARD = ROOT / "05_dashboard"

EVIDENCE = ROOT / "06_tests" / "evidence" / "M15"

sys.path.insert(
    0,
    str(DASHBOARD)
)


def main():

    started = time.perf_counter()

    results = []

    configurations = [

        ("HDFS", "LARGE"),

        ("LOCAL", "LARGE"),

        ("LOCAL", "TEST"),

        ("LOCAL", "DEV")

    ]

    for backend, profile in configurations:

        print(
            f"\n===== {backend} / {profile} ====="
        )

        app = AppTest.from_file(

            str(DASHBOARD / "app.py"),

            default_timeout=120

        )

        app.run()

        assert not app.exception

        app.sidebar.selectbox[0].set_value(
            backend
        ).run()

        app.sidebar.selectbox[1].set_value(
            profile
        ).run()

        pages = list(

            app.sidebar.radio[0].options

        )

        assert len(pages) == 8

        for page in pages:

            page_started = time.perf_counter()

            app.sidebar.radio[0].set_value(
                page
            ).run()

            errors = [

                str(item.message)

                for item in app.exception

            ]

            errors.extend([

                str(item.value)

                for item in app.error

            ])

            expected_source = (

                "LOCAL Structured Streaming"

                if page.startswith("06.")

                else (

                    "HDFS GOLD"

                    if backend == "HDFS"

                    else "LOCAL GOLD V1.0"

                )

            )

            messages = [

                str(item.value)

                for item in app.caption

            ]

            messages.extend([

                str(item.value)

                for item in app.info

            ])

            if not any(

                expected_source in message

                for message in messages

            ):

                errors.append(
                    "Data source label mismatch"
                )

            status = (

                "PASS"

                if not errors

                else "FAIL"

            )

            results.append({

                "backend": backend,

                "profile": profile,

                "page": page,

                "expected_source": expected_source,

                "status": status,

                "errors": errors,

                "duration_seconds": round(
                    time.perf_counter() - page_started,
                    3
                )

            })

            print(
                f"[{status}] "
                f"{backend}/{profile} - {page}"
            )

            for error in errors:

                print(error)

    passed = sum(

        result["status"] == "PASS"

        for result in results

    )

    failed = len(results) - passed

    summary = {

        "module": "M15.12",

        "test": "Dashboard Backend Integration",

        "expected_tests": 32,

        "executed_tests": len(results),

        "passed": passed,

        "failed": failed,

        "duration_seconds": round(
            time.perf_counter() - started,
            3
        ),

        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "status": (

            "PASS"

            if passed == 32 and failed == 0

            else "FAIL"

        ),

        "results": results

    }

    EVIDENCE.mkdir(
        parents=True,
        exist_ok=True
    )

    (
        EVIDENCE
        / "dashboard_hdfs_manifest.json"
    ).write_text(

        json.dumps(
            summary,
            indent=2,
            ensure_ascii=False
        ),

        encoding="utf-8"

    )

    print("\n===== DASHBOARD TEST SUMMARY =====")

    print("Tests :", len(results))
    print("Passed:", passed)
    print("Failed:", failed)

    if summary["status"] != "PASS":

        raise RuntimeError(
            "Dashboard integration failed"
        )

    print("M15_12_DASHBOARD_HDFS_PASS")


if __name__ == "__main__":
    main()