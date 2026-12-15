import streamlit as st
import plotly.express as px

from components.data_access import query_gold

from components.ui import (
    COLORS,
    page_header,
    metric_row,
    compact,
    number,
    chart,
    line,
    bar
)


def render(profile):

    page_header(

        "Executive Overview",

        "Tổng quan hệ thống phân tích "
        "tiêu thụ điện thông minh"

    )

    daily = query_gold(

        profile,

        "gold_daily",

        "SELECT * FROM data ORDER BY event_date"

    )

    cost = query_gold(

        profile,

        "gold_cost_daily",

        "SELECT SUM(estimated_cost_vnd) AS cost FROM data"

    )

    coverage = query_gold(

        profile,

        "gold_meter_daily",

        """
        SELECT
            SUM(expected_readings) AS expected,
            SUM(observed_readings) AS observed,
            SUM(missing_readings) AS missing
        FROM data
        """

    ).iloc[0]

    peak = query_gold(

        profile,

        "gold_zone_peak",

        """
        SELECT *
        FROM data
        ORDER BY peak_demand_kw DESC
        LIMIT 1
        """

    )

    energy = daily[
        "total_consumption_kwh"
    ].sum()

    coverage_pct = (
        coverage["observed"]
        / coverage["expected"]
        * 100
    )

    peak_value = (
        peak.iloc[0]["peak_demand_kw"]
        if not peak.empty
        else None
    )

    metric_row([

        ("Điện năng", compact(energy) + " kWh"),

        (
            "Chi phí ước tính",
            compact(cost.iloc[0]["cost"]) + " VND"
        ),

        ("Zone Peak", number(peak_value, 2) + " kW"),

        ("Data Coverage", number(coverage_pct, 2) + "%")

    ])

    line(

        daily,

        "event_date",

        "total_consumption_kwh",

        "Xu hướng tiêu thụ điện theo ngày"

    )

    zone = query_gold(

        profile,

        "gold_zone_daily",

        """
        SELECT
            zone_id,
            SUM(total_consumption_kwh) AS total_kwh
        FROM data
        GROUP BY zone_id
        ORDER BY total_kwh DESC
        """

    )

    customer = query_gold(

        profile,

        "gold_customer_daily",

        """
        SELECT
            customer_type,
            SUM(total_consumption_kwh) AS total_kwh
        FROM data
        GROUP BY customer_type
        """

    )

    left, right = st.columns([3, 2])

    with left:

        bar(

            zone,

            "zone_id",

            "total_kwh",

            "Tiêu thụ điện theo khu vực"

        )

    with right:

        fig = px.pie(

            customer,

            names="customer_type",

            values="total_kwh",

            hole=0.65,

            title="Cơ cấu tiêu thụ",

            color_discrete_sequence=COLORS

        )

        chart(fig)

    metrics = query_gold(

        profile,

        "gold_anomaly_metrics"

    )

    capacity = metrics[
        metrics["detector"] == "CAPACITY_SPIKE"
    ]

    if not capacity.empty:

        record = capacity.iloc[0]

        metric_row([

            ("Capacity Precision",
             number(record["precision"] * 100, 2) + "%"),

            ("Capacity Recall",
             number(record["recall"] * 100, 2) + "%"),

            ("Capacity F1",
             number(record["f1_score"] * 100, 2) + "%"),

            ("Capacity Alerts",
             number(record["tp"] + record["fp"]))

        ])

    st.caption(

        "Dữ liệu và biểu giá mô phỏng. "
        "Chi phí không phải hóa đơn thực tế. "
        "Điện năng quan sát vẫn có thể chứa Spike."

    )