import hashlib
import json
import math
import statistics
import time

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go


ROOT = Path(__file__).resolve().parents[2]

EVIDENCE = ROOT / "06_tests" / "evidence" / "M17"

CHARTS = EVIDENCE / "charts"

RESULTS = EVIDENCE / "results"

PROFILES = ["SMALL", "MEDIUM", "LARGE"]

STRATEGIES = ["BASELINE", "OPTIMIZED"]

EXPECTED_ROWS = {
    "SMALL": 576000,
    "MEDIUM": 2880000,
    "LARGE": 5760000
}

EXPECTED_OPERATORS = {
    "BASELINE": "SortMergeJoin",
    "OPTIMIZED": "BroadcastHashJoin"
}


def utc_now():

    return datetime.now(timezone.utc).isoformat()


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def save_json(path, payload):

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary = path.with_suffix(".json.tmp")

    temporary.write_text(
        json.dumps(
            payload,
            indent=2,
            ensure_ascii=False
        ),
        encoding="utf-8"
    )

    temporary.replace(path)


def require(condition, message):

    if not condition:
        raise AssertionError(message)


def fingerprint(rows):

    content = json.dumps(
        rows,
        sort_keys=True,
        separators=(",", ":")
    )

    return hashlib.sha256(
        content.encode("utf-8")
    ).hexdigest()


# =========================================================
# 01. INDEPENDENT RESULT RECONCILIATION
# =========================================================

def normalize(rows):

    return sorted(
        rows,
        key=lambda row: (
            row["zone_id"],
            row["customer_type"]
        )
    )


def compare_results(reference, candidate):

    reference = normalize(reference)
    candidate = normalize(candidate)

    if len(reference) != len(candidate):
        return False

    for expected, actual in zip(reference, candidate):

        if expected.keys() != actual.keys():
            return False

        for name, value in expected.items():

            other = actual[name]

            if isinstance(value, float):

                if not isinstance(other, (int, float)):
                    return False

                if not math.isclose(
                    value,
                    other,
                    rel_tol=1e-9,
                    abs_tol=1e-6
                ):
                    return False

            elif value != other:

                return False

    return True


def reconcile_runs(manifest):

    require(
        manifest["status"] == "PASS"
        and manifest["scope"] == "ALL"
        and manifest["measured_runs"] == 18
        and manifest["warmup_runs"] == 6,
        "Invalid benchmark manifest"
    )

    runs = manifest["runs"]

    require(
        len(runs) == 24,
        "Expected 24 runs"
    )

    expected_inventory = {
        (profile, strategy, phase, iteration)
        for profile in PROFILES
        for strategy in STRATEGIES
        for phase, iterations in [
            ("WARMUP", [1]),
            ("MEASURED", [1, 2, 3])
        ]
        for iteration in iterations
    }

    actual_inventory = {
        (
            run["profile"],
            run["strategy"],
            run["phase"],
            run["iteration"]
        )
        for run in runs
    }

    require(
        actual_inventory == expected_inventory,
        "Run inventory mismatch"
    )

    checks = []

    for profile in PROFILES:

        selected = [
            run
            for run in runs
            if run["profile"] == profile
        ]

        reference_run = next(
            run for run in selected
            if run["phase"] == "WARMUP"
            and run["strategy"] == "BASELINE"
        )

        reference = read_json(
            ROOT / reference_run["result_file"]
        )

        for run in selected:

            plan_path = ROOT / run["plan_file"]

            result_path = ROOT / run["result_file"]

            require(
                plan_path.is_file()
                and result_path.is_file(),
                "Missing run evidence"
            )

            plan = plan_path.read_text(
                encoding="utf-8"
            )

            rows = read_json(result_path)

            expected_operator = EXPECTED_OPERATORS[
                run["strategy"]
            ]

            other_operator = EXPECTED_OPERATORS[
                "OPTIMIZED"
                if run["strategy"] == "BASELINE"
                else "BASELINE"
            ]

            plan_match = (
                expected_operator in plan
                and other_operator not in plan
                and "AdaptiveSparkPlan" not in plan
                and "InMemoryTableScan" not in plan
            )

            result_equal = compare_results(
                reference,
                rows
            )

            hash_match = (
                fingerprint(rows)
                == run["result_sha256"]
            )

            grain = {
                (
                    row["zone_id"],
                    row["customer_type"]
                )
                for row in rows
            }

            row_count = sum(
                row["reading_count"]
                for row in rows
            )

            meter_count = sum(
                row["active_meters"]
                for row in rows
            )

            metrics_valid = (
                row_count == EXPECTED_ROWS[profile]
                and run["input_rows"] == row_count
                and run["joined_rows"] == row_count
                and meter_count == run["input_meters"]
                and meter_count == run["active_meters"]
                and len(grain) == len(rows)
                and len(rows) == run["output_groups"]
                and math.isfinite(
                    run["processing_seconds"]
                )
                and run["processing_seconds"] > 0
            )

            passed = all([
                plan_match,
                result_equal,
                hash_match,
                metrics_valid,
                run["status"] == "PASS"
            ])

            check = {
                "profile": profile,
                "strategy": run["strategy"],
                "phase": run["phase"],
                "iteration": run["iteration"],
                "plan_match": plan_match,
                "result_equal": result_equal,
                "hash_match": hash_match,
                "metrics_valid": metrics_valid,
                "status": "PASS" if passed else "FAIL"
            }

            checks.append(check)

            print(
                f"[{check['status']}] "
                f"{profile}/"
                f"{run['strategy']}/"
                f"{run['phase']}/"
                f"{run['iteration']}"
            )

    passed = sum(
        check["status"] == "PASS"
        for check in checks
    )

    summary = {
        "module": "M17.05",
        "run_id": manifest["run_id"],
        "expected_runs": 24,
        "executed_runs": len(checks),
        "passed": passed,
        "failed": len(checks) - passed,
        "measured_runs": 18,
        "warmup_runs": 6,
        "checks": checks,
        "checked_at_utc": utc_now(),
        "status": "PASS" if passed == 24 else "FAIL"
    }

    save_json(
        EVIDENCE / "result_reconciliation.json",
        summary
    )

    require(
        summary["status"] == "PASS",
        "Result reconciliation failed"
    )

    print("M17_05_RESULT_RECONCILIATION_PASS")

    return summary


# =========================================================
# 02. RECOMPUTE PERFORMANCE METRICS
# =========================================================

def calculate_performance(manifest):

    measured = [
        row for row in manifest["runs"]
        if row["phase"] == "MEASURED"
    ]

    df = pd.DataFrame(measured)

    summary = []

    for profile in PROFILES:

        baseline = df[
            (df["profile"] == profile)
            & (df["strategy"] == "BASELINE")
        ]

        optimized = df[
            (df["profile"] == profile)
            & (df["strategy"] == "OPTIMIZED")
        ]

        require(
            len(baseline) == 3
            and len(optimized) == 3,
            f"Invalid run count: {profile}"
        )

        baseline_times = (
            baseline["processing_seconds"].tolist()
        )

        optimized_times = (
            optimized["processing_seconds"].tolist()
        )

        baseline_median = statistics.median(
            baseline_times
        )

        optimized_median = statistics.median(
            optimized_times
        )

        rows = EXPECTED_ROWS[profile]

        baseline_mean = statistics.mean(
            baseline_times
        )

        optimized_mean = statistics.mean(
            optimized_times
        )

        baseline_std = statistics.stdev(
            baseline_times
        )

        optimized_std = statistics.stdev(
            optimized_times
        )

        baseline_total = statistics.median(
            baseline["query_total_seconds"].tolist()
        )

        optimized_total = statistics.median(
            optimized["query_total_seconds"].tolist()
        )

        summary.append({

            "profile": profile,

            "input_rows": rows,

            "raw_size_mib": float(
                baseline.iloc[0]["raw_size_bytes"]
                / 1024**2
            ),

            "input_partitions": int(
                baseline.iloc[0]["input_partitions"]
            ),

            "baseline_median_seconds": baseline_median,

            "optimized_median_seconds": optimized_median,

            "baseline_median_total_seconds": baseline_total,

            "optimized_median_total_seconds": optimized_total,

            "total_query_speedup": (
                baseline_total / optimized_total
            ),

            "baseline_throughput": rows / baseline_median,

            "optimized_throughput": rows / optimized_median,

            "baseline_min_seconds": min(baseline_times),

            "baseline_max_seconds": max(baseline_times),

            "optimized_min_seconds": min(optimized_times),

            "optimized_max_seconds": max(optimized_times),

            "baseline_stdev_seconds": baseline_std,

            "optimized_stdev_seconds": optimized_std,

            "baseline_cv_pct": (
                baseline_std / baseline_mean * 100
            ),

            "optimized_cv_pct": (
                optimized_std / optimized_mean * 100
            ),

            "speedup": (
                baseline_median / optimized_median
            ),

            "runtime_reduction_pct": (
                1 - optimized_median / baseline_median
            ) * 100,

            "result_equal": True,

            "status": "PASS"

        })

    # Reconcile recomputed metrics with M17 benchmark.

    for row in summary:

        expected = next(
            item
            for item in manifest["performance"]
            if item["profile"] == row["profile"]
        )

        for key in [
            "baseline_median_seconds",
            "optimized_median_seconds",
            "speedup",
            "runtime_reduction_pct"
        ]:

            require(
                math.isclose(
                    row[key],
                    expected[key],
                    rel_tol=1e-6,
                    abs_tol=0.0001
                ),
                f"Performance mismatch: "
                f"{row['profile']}/{key}"
            )

    return df, pd.DataFrame(summary)


# =========================================================
# 03. PLOTLY CHART EXPORT
# =========================================================

def save_chart(fig, filename, title, y_title):

    fig.update_layout(
        title=title,
        template="plotly_white",
        font=dict(
            family="Arial",
            size=15
        ),
        yaxis_title=y_title,
        legend=dict(
            orientation="h",
            y=1.12
        ),
        margin=dict(
            l=70,
            r=30,
            t=110,
            b=65
        ),
        width=1100,
        height=650
    )

    target = CHARTS / filename

    fig.write_html(
        str(target),
        include_plotlyjs=True
    )

    require(
        target.is_file()
        and target.stat().st_size > 0,
        f"Chart export failed: {filename}"
    )

    print(f"[PASS] Chart: {filename}")

    return {
        "file": filename,
        "size_bytes": target.stat().st_size
    }


def create_charts(runs, summary):

    CHARTS.mkdir(
        parents=True,
        exist_ok=True
    )

    charts = []

    baseline_color = "#64748B"

    optimized_color = "#2563EB"

    # 01. Median runtime

    fig = go.Figure()

    for name, column, color in [

        (
            "SortMergeJoin",
            "baseline_median_seconds",
            baseline_color
        ),

        (
            "BroadcastHashJoin",
            "optimized_median_seconds",
            optimized_color
        )

    ]:

        fig.add_bar(
            x=summary["profile"],
            y=summary[column],
            name=name,
            marker_color=color,
            text=summary[column].round(3),
            textposition="outside"
        )

    fig.update_layout(barmode="group")

    charts.append(save_chart(
        fig,
        "01_median_runtime.html",
        "Spark Join Benchmark - Median Runtime",
        "Seconds"
    ))

    # 02. Throughput

    fig = go.Figure()

    fig.add_bar(
        x=summary["profile"],
        y=summary["baseline_throughput"],
        name="SortMergeJoin",
        marker_color=baseline_color
    )

    fig.add_bar(
        x=summary["profile"],
        y=summary["optimized_throughput"],
        name="BroadcastHashJoin",
        marker_color=optimized_color
    )

    fig.update_layout(barmode="group")

    charts.append(save_chart(
        fig,
        "02_throughput.html",
        "Spark Join Benchmark - Throughput",
        "Records / Second"
    ))

    # 03. Speedup

    fig = go.Figure()

    fig.add_scatter(
        x=summary["profile"],
        y=summary["speedup"],
        mode="lines+markers+text",
        text=[
            f"{value:.3f}x"
            for value in summary["speedup"]
        ],
        textposition="top center",
        line=dict(
            width=3,
            color=optimized_color
        ),
        marker=dict(size=11),
        name="Speedup"
    )

    fig.add_hline(
        y=1,
        line_dash="dash",
        annotation_text="Baseline = 1x"
    )

    charts.append(save_chart(
        fig,
        "03_speedup.html",
        "Broadcast Join Speedup",
        "Speedup (x)"
    ))

    # 04. Runtime reduction

    fig = go.Figure()

    fig.add_bar(
        x=summary["profile"],
        y=summary["runtime_reduction_pct"],
        marker_color=optimized_color,
        text=[
            f"{value:.2f}%"
            for value in summary[
                "runtime_reduction_pct"
            ]
        ],
        textposition="outside",
        name="Runtime reduction"
    )

    charts.append(save_chart(
        fig,
        "04_runtime_reduction.html",
        "Runtime Reduction after Optimization",
        "Reduction (%)"
    ))

    # 05. Run variability

    fig = go.Figure()

    for strategy, color in [
        ("BASELINE", baseline_color),
        ("OPTIMIZED", optimized_color)
    ]:

        subset = runs[
            runs["strategy"] == strategy
        ]

        fig.add_box(
            x=subset["profile"],
            y=subset["processing_seconds"],
            name=strategy,
            marker_color=color,
            boxpoints="all",
            jitter=0.25,
            pointpos=0
        )

    fig.update_layout(boxmode="group")

    charts.append(save_chart(
        fig,
        "05_run_variability.html",
        "Runtime Variability - Three Runs per Strategy",
        "Seconds"
    ))

    # 06. Scalability by input size

    fig = go.Figure()

    for name, column, color in [
        (
            "SortMergeJoin",
            "baseline_median_seconds",
            baseline_color
        ),
        (
            "BroadcastHashJoin",
            "optimized_median_seconds",
            optimized_color
        )
    ]:

        fig.add_scatter(
            x=summary["input_rows"],
            y=summary[column],
            mode="lines+markers",
            name=name,
            line=dict(
                width=3,
                color=color
            )
        )

    fig.update_xaxes(
        title="Input Records",
        tickvals=[
            576000,
            2880000,
            5760000
        ],
        ticktext=[
            "0.576M",
            "2.88M",
            "5.76M"
        ]
    )

    charts.append(save_chart(
        fig,
        "06_scalability.html",
        "Runtime versus Dataset Scale",
        "Seconds"
    ))

    return charts


# =========================================================
# 04. MAIN
# =========================================================

def main():

    started = time.perf_counter()

    manifest = read_json(
        EVIDENCE / "batch_benchmark_ALL.json"
    )

    reconciliation = reconcile_runs(manifest)

    runs, summary = calculate_performance(
        manifest
    )

    RESULTS.mkdir(
        parents=True,
        exist_ok=True
    )

    summary.to_csv(
        RESULTS / "performance_summary.csv",
        index=False,
        encoding="utf-8-sig",
        float_format="%.6f"
    )

    charts = create_charts(
        runs,
        summary
    )

    performance = json.loads(
        summary.to_json(orient="records")
    )

    result = {

        "module": "M17.06",

        "run_id": manifest["run_id"],

        "profiles": 3,

        "measured_runs": 18,

        "warmup_runs": 6,

        "reconciled_runs": reconciliation["passed"],

        "generated_charts": len(charts),

        "initialization_seconds": (
            manifest["initialization_seconds"]
        ),

        "benchmark_duration_seconds": (
            manifest["duration_seconds"]
        ),

        "performance": performance,

        "charts": charts,

        "limitations": [
            "Three measured runs per configuration",
            "Warm-up benchmark; OS cache not cleared",
            "Spark local mode",
            "Single DataNode HDFS",
            "Query-specific throughput",
            "No distributed cluster scaling test"
        ],

        "duration_seconds": round(
            time.perf_counter() - started,
            3
        ),

        "checked_at_utc": utc_now(),

        "status": "PASS"

    }

    save_json(
        EVIDENCE / "performance_analysis.json",
        result
    )

    print("\n===== PERFORMANCE ANALYSIS =====")

    print(
        summary[[
            "profile",
            "baseline_median_seconds",
            "optimized_median_seconds",
            "speedup",
            "runtime_reduction_pct"
        ]].to_string(index=False)
    )

    print("Charts:", len(charts))

    print("M17_06_PERFORMANCE_ANALYSIS_PASS")


if __name__ == "__main__":

    main()