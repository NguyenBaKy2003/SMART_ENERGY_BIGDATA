import pandas as pd
import streamlit as st

from components.data_access import (
    query_gold,
    load_manifest,
    get_backend
)

from components.ui import (
    page_header,
    metric_row,
    number,
    bar,
    line,
    download_csv
)


def safe_percentage(numerator, denominator):

    if denominator == 0:
        return 0.0

    return numerator / denominator * 100


def render(profile):

    backend = get_backend()

    page_header(
        "Data Quality & ETL",
        "Giám sát chất lượng dữ liệu "
        "và hiệu năng pipeline"
    )

    st.caption(
        f"Storage Backend: {backend} | "
        f"Dataset Profile: {profile}"
    )

    # =====================================================
    # 01. LOAD GOLD DATA
    # =====================================================

    df = query_gold(
        profile,
        "gold_meter_daily"
    )

    if df.empty:

        st.warning(
            "Không có dữ liệu chất lượng công tơ."
        )

        return

    # =====================================================
    # 02. DATA QUALITY KPI
    # =====================================================

    expected = df["expected_readings"].sum()
    observed = df["observed_readings"].sum()
    missing = df["missing_readings"].sum()
    valid = df["valid_intervals"].sum()

    coverage = safe_percentage(
        observed,
        expected
    )

    missing_rate = safe_percentage(
        missing,
        expected
    )

    valid_slot_coverage = safe_percentage(
        valid,
        expected
    )

    metric_row([

        ("Expected", number(expected)),

        ("Observed", number(observed)),

        ("Missing", number(missing)),

        (
            "Coverage",
            number(coverage, 2) + "%"
        )

    ])

    metric_row([

        (
            "Valid Intervals",
            number(valid)
        ),

        (
            "Missing Rate",
            number(missing_rate, 2) + "%"
        ),

        (
            "Valid Slot Coverage",
            number(valid_slot_coverage, 2) + "%"
        )

    ])

    # =====================================================
    # 03. DATA RECONCILIATION
    # =====================================================

    st.subheader("Data Reconciliation")

    if (
        expected > 0
        and expected == observed + missing
        and 0 <= valid <= observed
        and missing >= 0
    ):

        st.success(
            "PASS — Expected = Observed + Missing | "
            f"{number(expected)} = "
            f"{number(observed)} + "
            f"{number(missing)}"
        )

    else:

        st.error(
            "Data Reconciliation Failed"
        )

    # =====================================================
    # 04. DAILY COVERAGE
    # =====================================================

    daily = df.groupby(
        "event_date",
        as_index=False
    )[

        [
            "expected_readings",
            "observed_readings",
            "missing_readings",
            "valid_intervals"
        ]

    ].sum()

    daily["coverage_pct"] = (

        daily["observed_readings"]

        .div(
            daily["expected_readings"].replace(
                0, float("nan")
            )
        )

        .mul(100)

        .fillna(0)

    )

    daily["valid_slot_coverage_pct"] = (

        daily["valid_intervals"]

        .div(
            daily["expected_readings"].replace(
                0, float("nan")
            )
        )

        .mul(100)

        .fillna(0)

    )

    line(

        daily,

        "event_date",

        "coverage_pct",

        "Reading Coverage theo ngày (%)"

    )

    line(

        daily,

        "event_date",

        "valid_slot_coverage_pct",

        "Valid Slot Coverage theo ngày (%)"

    )

    # =====================================================
    # 05. ZONE DATA QUALITY
    # =====================================================

    zone = df.groupby(

        "zone_id",

        as_index=False

    )[

        [
            "expected_readings",
            "observed_readings",
            "missing_readings",
            "valid_intervals"
        ]

    ].sum()

    zone["missing_rate_pct"] = (

        zone["missing_readings"]

        .div(
            zone["expected_readings"].replace(
                0, float("nan")
            )
        )

        .mul(100)

        .fillna(0)

    )

    bar(

        zone,

        "zone_id",

        "missing_readings",

        "Missing Readings theo khu vực"

    )

    bar(

        zone,

        "zone_id",

        "missing_rate_pct",

        "Missing Rate theo khu vực (%)"

    )

    st.dataframe(

        zone,

        use_container_width=True,

        hide_index=True

    )

    download_csv(

        zone,

        f"data_quality_zone_{backend}_{profile}.csv"

    )

    # =====================================================
    # 06. ETL MANIFEST INVENTORY
    # =====================================================

    manifests = {

        "M03": "manifest.json",

        "M04": "bronze/manifest.json",

        "M05": "silver/quality_manifest.json",

        "M06": "silver/consumption_manifest.json",

        "M07": "gold/aggregation_manifest.json",

        "M08": "gold/cost_manifest.json",

        "M09": "gold/anomaly_manifest.json"

    }

    records = []
    missing_manifests = []

    for module, path in manifests.items():

        manifest = load_manifest(

            profile,

            path

        )

        if not manifest:

            missing_manifests.append(path)

            continue

        duration = manifest.get(

            "duration_seconds",

            manifest.get("generation_seconds")

        )

        initialization = manifest.get(

            "initialization_seconds"

        )

        processing = manifest.get(

            "processing_seconds"

        )

        records.append({

            "module": manifest.get(
                "module",
                module
            ),

            "legacy_module": module,

            "storage_backend": backend,

            "status": manifest.get(
                "status",
                "UNKNOWN"
            ),

            "initialization_seconds":
                initialization,

            "processing_seconds":
                processing,

            "duration_seconds":
                duration,

            "rows_per_second":
                manifest.get(
                    "rows_per_second"
                ),

            "batch_id":
                manifest.get("batch_id"),

            "checked_at_utc":
                manifest.get("checked_at_utc")

        })

    # =====================================================
    # 07. ETL RUNTIME MONITORING
    # =====================================================

    st.divider()

    st.subheader("ETL Runtime Monitoring")

    st.caption(
        "Số liệu thời gian thực thi từ các Manifest. "
        "Không phải benchmark hiệu năng có kiểm soát."
    )

    if missing_manifests:

        st.warning(

            "Thiếu Manifest: "

            + ", ".join(missing_manifests)

        )

    benchmark = pd.DataFrame(records)

    if benchmark.empty:

        st.warning(
            "Không tìm thấy ETL Manifest."
        )

        return

    passed = (
        benchmark["status"] == "PASS"
    ).sum()

    failed = (
        benchmark["status"] == "FAIL"
    ).sum()

    total_duration = benchmark[
        "duration_seconds"
    ].sum(min_count=1)

    metric_row([

        (
            "Available Manifests",
            f"{len(benchmark)}/{len(manifests)}"
        ),

        (
            "Passed Modules",
            number(passed)
        ),

        (
            "Failed Modules",
            number(failed)
        ),

        (
            "Sum of Module Durations",
            (
                number(total_duration, 2) + " s"
                if pd.notna(total_duration)
                else "N/A"
            )
        )

    ])

    duration_df = benchmark.dropna(

        subset=["duration_seconds"]

    )

    if not duration_df.empty:

        bar(

            duration_df,

            "module",

            "duration_seconds",

            "Total Runtime theo Module (seconds)"

        )

    processing_df = benchmark.dropna(

        subset=["processing_seconds"]

    )

    if not processing_df.empty:

        bar(

            processing_df,

            "module",

            "processing_seconds",

            "Processing Runtime theo Module (seconds)"

        )

    initialization_df = benchmark.dropna(

        subset=["initialization_seconds"]

    )

    if not initialization_df.empty:

        bar(

            initialization_df,

            "module",

            "initialization_seconds",

            "Spark Initialization Time (seconds)"

        )

    throughput_df = benchmark.dropna(

        subset=["rows_per_second"]

    )

    if not throughput_df.empty:

        bar(

            throughput_df,

            "module",

            "rows_per_second",

            "Pipeline Throughput (records/second)"

        )

    # =====================================================
    # 08. ETL DETAIL
    # =====================================================

    st.subheader("ETL Execution Details")

    st.dataframe(

        benchmark,

        use_container_width=True,

        hide_index=True

    )

    download_csv(

        benchmark,

        f"etl_runtime_{backend}_{profile}.csv"

    )

    st.info(

        "Runtime giữa các module có thể bao gồm "
        "những phạm vi kiểm thử khác nhau. "
        "Benchmark S/M/L có kiểm soát "
        "được thực hiện riêng tại M17."

    )