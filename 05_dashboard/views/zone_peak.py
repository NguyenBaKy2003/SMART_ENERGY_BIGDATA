import pandas as pd
import streamlit as st
import plotly.express as px

from components.data_access import query_gold

from components.ui import (
    page_header,
    metric_row,
    number,
    chart,
    line,
    download_csv
)


def render(profile):

    page_header(

        "Zone & Peak Demand",

        "Phân tích phụ tải đồng thời "
        "và giờ cao điểm theo khu vực"

    )

    interval = query_gold(

        profile,

        "gold_zone_interval",

        """
        SELECT *
        FROM data
        ORDER BY event_time
        """

    )

    zone = st.selectbox(

        "Khu vực",

        sorted(interval["zone_id"].unique())

    )

    df = interval[
        interval["zone_id"] == zone
    ].copy()

    df["local_event_time"] = pd.to_datetime(
        df["local_event_time"]
    )

    peak = query_gold(

        profile,

        "gold_zone_peak",

        """
        SELECT *
        FROM data
        WHERE zone_id = ?
        ORDER BY peak_demand_kw DESC
        """,

        [zone]

    )

    if not peak.empty:

        best = peak.iloc[0]

        metric_row([

            ("Peak Demand",
             number(best["peak_demand_kw"], 2) + " kW"),

            ("Zone Capacity",
             number(best["zone_capacity_kw"], 2) + " kW"),

            ("Peak Coverage",
             number(best["meter_coverage"] * 100, 2) + "%"),

            ("Peak Time",
             str(best["peak_time_local"]))

        ])

    line(

        df,

        "local_event_time",

        "observed_zone_kw",

        "Biểu đồ phụ tải theo thời gian"

    )

    if not peak.empty:

        line(

            peak.sort_values("event_date"),

            "event_date",

            "peak_demand_kw",

            "Daily Peak Demand"

        )

    df["hour"] = df[
        "local_event_time"
    ].dt.hour

    df["day"] = df[
        "local_event_time"
    ].dt.date

    matrix = df.pivot_table(

        index="day",

        columns="hour",

        values="observed_zone_kw",

        aggfunc="mean"

    )

    fig = px.imshow(

        matrix,

        aspect="auto",

        color_continuous_scale="Viridis",

        labels=dict(

            x="Giờ trong ngày",

            y="Ngày",

            color="kW"

        ),

        title="Load Profile Heatmap"

    )

    chart(fig)

    st.subheader("Danh sách Daily Peaks")

    st.dataframe(

        peak,

        use_container_width=True,

        hide_index=True

    )

    download_csv(
        peak,
        f"{zone}_daily_peak.csv"
    )

    st.caption(

        "Peak được xác định trên các khoảng có "
        "độ phủ công tơ hợp lệ từ 95%. "
        "Công suất quan sát có thể chứa Spike."

    )