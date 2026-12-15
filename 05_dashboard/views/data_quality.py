import pandas as pd
import streamlit as st

from components.data_access import (

    query_gold,

    load_manifest

)

from components.ui import (

    page_header,

    metric_row,

    number,

    bar,

    line,

    download_csv

)


def render(profile):

    page_header(

        "Data Quality & ETL",

        "Giám sát chất lượng dữ liệu "
        "và hiệu năng pipeline"

    )

    df = query_gold(

        profile,

        "gold_meter_daily"

    )

    expected = df["expected_readings"].sum()

    observed = df["observed_readings"].sum()

    missing = df["missing_readings"].sum()

    valid = df["valid_intervals"].sum()

    metric_row([

        ("Expected", number(expected)),

        ("Observed", number(observed)),

        ("Missing", number(missing)),

        ("Coverage",
         number(observed / expected * 100, 2) + "%")

    ])

    metric_row([

        ("Valid Intervals", number(valid)),

        ("Missing Rate",
         number(missing / expected * 100, 2) + "%"),

        ("Valid Slot Coverage",
         number(valid / expected * 100, 2) + "%")

    ])

    daily = df.groupby(

        "event_date",

        as_index=False

    )[

        ["expected_readings",
         "observed_readings",
         "missing_readings",
         "valid_intervals"]

    ].sum()

    daily["coverage_pct"] = (

        daily["observed_readings"]

        / daily["expected_readings"]

        * 100

    )

    line(

        daily,

        "event_date",

        "coverage_pct",

        "Reading Coverage theo ngày"

    )

    zone = df.groupby(

        "zone_id",

        as_index=False

    )["missing_readings"].sum()

    bar(

        zone,

        "zone_id",

        "missing_readings",

        "Missing Readings theo khu vực"

    )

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

    for module, path in manifests.items():

        manifest = load_manifest(
            profile,
            path
        )

        if not manifest:
            continue

        duration = manifest.get(

            "duration_seconds",

            manifest.get("generation_seconds")

        )

        records.append({

            "module": module,

            "status": manifest.get(
                "status", "UNKNOWN"
            ),

            "duration_seconds": duration,

            "rows_per_second": manifest.get(
                "rows_per_second"
            )

        })

    benchmark = pd.DataFrame(records)

    st.subheader("ETL Pipeline Benchmark")

    if not benchmark.empty:

        bar(

            benchmark,

            "module",

            "duration_seconds",

            "Processing Duration – seconds"

        )

        st.dataframe(

            benchmark,

            use_container_width=True,

            hide_index=True

        )

        download_csv(
            benchmark,
            "etl_benchmark.csv"
        )