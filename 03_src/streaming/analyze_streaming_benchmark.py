import json
import math

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go


ROOT = Path(__file__).resolve().parents[2]

EVIDENCE = ROOT / "06_tests" / "evidence" / "M18"

CHARTS = EVIDENCE / "charts"


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def require(condition, message):

    if not condition:
        raise AssertionError(message)


def save_chart(fig, filename, title, ylabel):

    fig.update_layout(
        title=title,
        template="plotly_white",
        font=dict(
            family="Arial",
            size=15
        ),
        yaxis_title=ylabel,
        width=1100,
        height=650,
        margin=dict(
            l=70,
            r=30,
            t=100,
            b=65
        )
    )

    target = CHARTS / filename

    fig.write_html(
        str(target),
        include_plotlyjs=True
    )

    print("[PASS] Chart:", filename)

    return {
        "file": filename,
        "size_bytes": target.stat().st_size
    }


def main():

    manifest = read_json(

        EVIDENCE / "streaming_benchmark_ALL.json"

    )

    reliability = read_json(

        EVIDENCE / "streaming_reliability.json"

    )

    require(
        manifest["status"] == "PASS"
        and manifest["scope"] == "ALL"
        and manifest["identical_replay_input"]
        and manifest["identical_output_event_ids"],
        "Streaming benchmark not accepted"
    )

    require(
        reliability["status"] == "PASS"
        and reliability["completed_tests"] == 3,
        "Reliability tests not accepted"
    )

    scenarios = sorted(
        manifest["scenarios"],
        key=lambda row: row["target_rate"]
    )

    require(
        [row["target_rate"] for row in scenarios]
        == [100, 1000],
        "Unexpected streaming scenarios"
    )

    require(
        len({
            row["input_sha256"]
            for row in scenarios
        }) == 1,
        "Different replay datasets"
    )

    require(
        len({
            row["output_event_ids_sha256"]
            for row in scenarios
        }) == 1,
        "Different output events"
    )

    latency_data = {}

    backlog_data = {}

    progress_data = {}

    # -------------------------------------------------
    # Independent metric reconciliation.
    # -------------------------------------------------

    for scenario in scenarios:

        rate = scenario["target_rate"]

        folder = (

            ROOT

            / scenario["scenario_directory"]

            / "evidence"

        )

        latency = pd.read_csv(
            folder / "event_latency.csv"
        )

        backlog = pd.read_csv(
            folder / "backlog_metrics.csv"
        )

        progress = pd.read_csv(
            folder / "microbatch_metrics.csv"
        )

        publications = pd.read_csv(
            folder / "publication_metrics.csv"
        )

        progress = progress.drop_duplicates(
            subset=["batch_id"],
            keep="last"
        )

        rate_error = abs(

            scenario["actual_replay_rate"] - rate

        ) / rate

        require(
            rate_error <= 0.01,
            f"Replay rate outside 1% tolerance: {rate}"
        )

        require(
            scenario["status"] == "PASS"
            and scenario["passed_checks"] == 8
            and scenario["executed_checks"] == 8,
            f"Scenario checks incomplete: {rate}"
        )

        require(
            publications["events"].sum() == 12000
            and scenario["published_events"] == 12000,
            f"Published count mismatch: {rate}"
        )

        require(
            progress["input_rows"].sum() == 12000,
            f"Consumed count mismatch: {rate}"
        )

        require(
            len(latency)
            == scenario["processed_unique_events"]
            == scenario["expected_unique_events"],
            f"Latency sample mismatch: {rate}"
        )

        require(
            latency["event_id"].is_unique,
            f"Duplicate sink ID: {rate}"
        )

        require(
            scenario["missing_event_ids"] == 0
            and scenario["unexpected_event_ids"] == 0,
            f"Output reconciliation failed: {rate}"
        )

        require(
            progress[
                "watermark_dropped_rows"
            ].sum() == 0,
            f"Unexpected watermark drop: {rate}"
        )

        require(
            (
                latency["sink_observed_epoch_ms"]
                - latency["replay_epoch_ms"]
                == latency["latency_ms"]
            ).all(),
            f"Latency calculation mismatch: {rate}"
        )

        require(
            latency["latency_ms"].min() >= 0,
            f"Negative event latency: {rate}"
        )

        for probability, key in [

            (0.50, "p50_latency_ms"),

            (0.95, "p95_latency_ms"),

            (0.99, "p99_latency_ms")

        ]:

            actual = latency[
                "latency_ms"
            ].quantile(probability)

            require(
                math.isclose(
                    actual,
                    scenario[key],
                    abs_tol=0.001
                ),
                f"Percentile mismatch: {rate}/{key}"
            )

        require(
            backlog["observed_backlog"].max()
            == scenario["max_observed_backlog"]
            and backlog.iloc[-1]["observed_backlog"] == 0,
            f"Backlog mismatch: {rate}"
        )

        require(
            math.isclose(

                len(latency) / scenario["total_seconds"],

                scenario["effective_throughput"],

                rel_tol=1e-9

            ),
            f"Throughput mismatch: {rate}"
        )

        latency_data[rate] = latency

        backlog_data[rate] = backlog

        progress_data[rate] = progress

        print(
            f"[PASS] Independent metrics: RATE {rate}"
        )

    require(

        set(latency_data[100]["event_id"])

        == set(latency_data[1000]["event_id"]),

        "Output event IDs differ between scenarios"

    )

    CHARTS.mkdir(
        parents=True,
        exist_ok=True
    )

    df = pd.DataFrame(scenarios)

    labels = [
        f"RATE {rate}"
        for rate in df["target_rate"]
    ]

    charts = []

    # 01. Throughput

    fig = go.Figure()

    fig.add_bar(
        x=labels,
        y=df["actual_replay_rate"],
        name="Replay Rate"
    )

    fig.add_bar(
        x=labels,
        y=df["effective_throughput"],
        name="Effective Throughput"
    )

    fig.update_layout(barmode="group")

    charts.append(save_chart(
        fig,
        "01_streaming_throughput.html",
        "Streaming Throughput",
        "Events / Second"
    ))

    # 02. Latency percentiles

    fig = go.Figure()

    columns = [
        "mean_latency_ms",
        "p50_latency_ms",
        "p95_latency_ms",
        "p99_latency_ms",
        "max_latency_ms"
    ]

    for row in scenarios:

        fig.add_bar(

            x=["Mean", "P50", "P95", "P99", "Max"],

            y=[
                row[column] / 1000
                for column in columns
            ],

            name=f"RATE {row['target_rate']}"

        )

    fig.update_layout(barmode="group")

    charts.append(save_chart(
        fig,
        "02_streaming_latency.html",
        "Event-level Latency",
        "Seconds"
    ))

    # 03. Backlog timeline

    fig = go.Figure()

    for rate, backlog in backlog_data.items():

        fig.add_scatter(

            x=backlog["elapsed_seconds"],

            y=backlog["observed_backlog"],

            mode="lines+markers",

            name=f"RATE {rate}"

        )

    fig.update_xaxes(
        title="Elapsed Seconds"
    )

    charts.append(save_chart(
        fig,
        "03_streaming_backlog.html",
        "Observed Backlog over Time",
        "Pending Events"
    ))

    # 04. Latency distribution

    fig = go.Figure()

    for rate, latency in latency_data.items():

        fig.add_histogram(

            x=latency["latency_ms"] / 1000,

            histnorm="percent",

            name=f"RATE {rate}",

            opacity=0.55

        )

    fig.update_layout(barmode="overlay")

    fig.update_xaxes(
        title="Event Latency (Seconds)"
    )

    charts.append(save_chart(
        fig,
        "04_latency_distribution.html",
        "Event Latency Distribution",
        "Events (%)"
    ))

    # 05. Micro-batch runtime

    fig = go.Figure()

    for rate, progress in progress_data.items():

        active = progress[
            progress["input_rows"] > 0
        ]

        fig.add_scatter(

            x=active["batch_id"],

            y=active["trigger_execution_ms"],

            name=f"RATE {rate}",

            mode="lines+markers"

        )

    fig.add_hline(
        y=2000,
        line_dash="dash",
        annotation_text="Target trigger: 2000 ms"
    )

    fig.update_xaxes(title="Micro-batch ID")

    charts.append(save_chart(
        fig,
        "05_microbatch_runtime.html",
        "Micro-batch Trigger Execution",
        "Milliseconds"
    ))

    # 06. State store

    fig = go.Figure()

    for rate, progress in progress_data.items():

        fig.add_scatter(

            x=progress["batch_id"],

            y=progress["state_memory_bytes"] / 1024,

            mode="lines+markers",

            name=f"RATE {rate}"

        )

    fig.update_xaxes(title="Micro-batch ID")

    charts.append(save_chart(
        fig,
        "06_state_store_memory.html",
        "State Store Memory Usage",
        "KiB"
    ))

    # 07. Reconciliation

    fig = go.Figure()

    fig.add_bar(
        x=labels,
        y=df["published_events"],
        name="Published"
    )

    fig.add_bar(
        x=labels,
        y=df["consumed_input_rows"],
        name="Consumed"
    )

    fig.add_bar(
        x=labels,
        y=df["processed_unique_events"],
        name="Unique Sink Events"
    )

    fig.add_bar(
        x=labels,
        y=df["expected_duplicate_rows"],
        name="Duplicate Rows"
    )

    fig.update_layout(barmode="group")

    charts.append(save_chart(
        fig,
        "07_streaming_reconciliation.html",
        "Streaming Input and Output Reconciliation",
        "Records"
    ))

    # -------------------------------------------------
    # Export measured performance summary.
    # -------------------------------------------------

    export_columns = [

        "target_rate",

        "published_events",

        "consumed_input_rows",

        "processed_unique_events",

        "expected_duplicate_rows",

        "source_late_events",

        "watermark_dropped_rows",

        "actual_replay_rate",

        "effective_throughput",

        "mean_latency_ms",

        "p50_latency_ms",

        "p95_latency_ms",

        "p99_latency_ms",

        "max_latency_ms",

        "max_observed_backlog",

        "final_observed_backlog",

        "replay_seconds",

        "drain_seconds",

        "total_seconds",

        "status"

    ]

    df[export_columns].to_csv(

        EVIDENCE / "streaming_performance_summary.csv",

        index=False,

        encoding="utf-8-sig",

        float_format="%.6f"

    )

    summary = {

        "module": "M18.08",

        "benchmark_run_id": manifest["run_id"],

        "reliability_run_id": reliability["run_id"],

        "scenarios": 2,

        "independently_reconciled_scenarios": 2,

        "generated_charts": len(charts),

        "charts": charts,

        "performance": json.loads(
            df[export_columns].to_json(
                orient="records"
            )
        ),

        "reliability_tests": (
            reliability["completed_tests"]
        ),

        "reliability_checks": (
            reliability["passed_checks"]
        ),

        "limitations": manifest["limitations"],

        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "status": "PASS"

    }

    (EVIDENCE / "streaming_performance_analysis.json").write_text(

        json.dumps(
            summary,
            indent=2
        ),

        encoding="utf-8"

    )

    print("\n===== STREAMING ANALYSIS SUMMARY =====")

    print(
        df[[
            "target_rate",
            "actual_replay_rate",
            "effective_throughput",
            "p95_latency_ms",
            "max_observed_backlog"
        ]].to_string(index=False)
    )

    print("Charts:", len(charts))

    print("M18_08_PERFORMANCE_ANALYSIS_PASS")


if __name__ == "__main__":
    main()