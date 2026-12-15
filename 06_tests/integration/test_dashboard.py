import json
import sys
import time

from pathlib import Path
from streamlit.testing.v1 import AppTest


ROOT = Path(__file__).resolve().parents[2]
DASHBOARD = ROOT / "05_dashboard"

sys.path.insert(0, str(DASHBOARD))


def main():

    started = time.perf_counter()

    results = []

    for profile in ["DEV", "TEST", "LARGE"]:

        print(f"\n===== PROFILE {profile} =====")

        app = AppTest.from_file(
            str(DASHBOARD / "app.py"),
            default_timeout=120
        )

        app.run()

        assert not app.exception

        app.sidebar.selectbox[0].set_value(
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
                str(error.message)
                for error in app.exception
            ]

            errors.extend([
                str(error.value)
                for error in app.error
            ])

            status = "PASS" if not errors else "FAIL"

            result = {
                "profile": profile,
                "page": page,
                "status": status,
                "duration_seconds": round(
                    time.perf_counter() - page_started,
                    3
                ),
                "errors": errors
            }

            results.append(result)

            print(f"[{status}] {profile} - {page}")

            for error in errors:
                print(error)

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = len(results) - passed

    summary = {
        "module": "M12",
        "tests": len(results),
        "passed": passed,
        "failed": failed,
        "duration_seconds": round(
            time.perf_counter() - started,
            3
        ),
        "status": "PASS" if failed == 0 else "FAIL",
        "results": results
    }

    output = (
        ROOT
        / "06_tests"
        / "evidence"
        / "final"
        / "dashboard_manifest.json"
    )

    output.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    output.write_text(
        json.dumps(
            summary,
            indent=4,
            ensure_ascii=False
        ),
        encoding="utf-8"
    )

    print("\n===== DASHBOARD TEST SUMMARY =====")
    print("Tests:", len(results))
    print("Passed:", passed)
    print("Failed:", failed)
    print("Evidence:", output)

    assert failed == 0

    print("M12_DASHBOARD_PASS")


if __name__ == "__main__":
    main()