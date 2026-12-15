import pandas as pd
import streamlit as st

from components.data_access import query_gold

from components.ui import (
    page_header,
    metric_row,
    number,
    compact,
    line,
    bar,
    download_csv
)


def render(profile):

    page_header(

        "Consumption Analysis",

        "Phân tích tiêu thụ theo ngày, "
        "khu vực và nhóm khách hàng"

    )

    df = query_gold(

        profile,

        "gold_meter_daily"

    )

    df["event_date"] = pd.to_datetime(
        df["event_date"]
    ).dt.date

    c1, c2, c3 = st.columns(3)

    with c1:

        dates = st.date_input(

            "Khoảng thời gian",

            value=(
                df["event_date"].min(),
                df["event_date"].max()
            ),

            min_value=df["event_date"].min(),

            max_value=df["event_date"].max()

        )

    with c2:

        zones = st.multiselect(

            "Khu vực",

            sorted(df["zone_id"].unique()),

            default=sorted(
                df["zone_id"].unique()
            )

        )

    with c3:

        customers = st.multiselect(

            "Loại khách hàng",

            sorted(df["customer_type"].unique()),

            default=sorted(
                df["customer_type"].unique()
            )

        )

    if len(dates) != 2:

        st.info("Chọn đầy đủ ngày bắt đầu và kết thúc.")

        return

    filtered = df[

        df["event_date"].between(
            dates[0], dates[1]
        )

        & df["zone_id"].isin(zones)

        & df["customer_type"].isin(customers)

    ]

    if filtered.empty:

        st.warning("Không có dữ liệu phù hợp.")

        return

    expected = filtered[
        "expected_readings"
    ].sum()

    observed = filtered[
        "observed_readings"
    ].sum()

    energy = filtered[
        "total_consumption_kwh"
    ].sum(min_count=1)

    metric_row([

        ("Điện năng", compact(energy) + " kWh"),

        ("Công tơ", number(
            filtered["meter_id"].nunique()
        )),

        ("Missing", number(
            filtered["missing_readings"].sum()
        )),

        ("Coverage", number(
            observed / expected * 100, 2
        ) + "%")

    ])

    daily = filtered.groupby(

        ["event_date", "customer_type"],

        as_index=False

    )["total_consumption_kwh"].sum(min_count=1)

    line(

        daily,

        "event_date",

        "total_consumption_kwh",

        "Xu hướng tiêu thụ theo nhóm khách hàng",

        color="customer_type"

    )

    zone = filtered.groupby(

        ["zone_id", "customer_type"],

        as_index=False

    )["total_consumption_kwh"].sum(min_count=1)

    bar(

        zone,

        "zone_id",

        "total_consumption_kwh",

        "Cơ cấu điện năng theo khu vực",

        color="customer_type"

    )

    ranking = filtered.groupby(

        ["meter_id", "zone_id", "customer_type"],

        as_index=False

    )["total_consumption_kwh"].sum(

        min_count=1

    ).sort_values(

        "total_consumption_kwh",

        ascending=False

    )

    st.subheader("Top công tơ tiêu thụ cao")

    st.dataframe(

        ranking.head(100),

        use_container_width=True,

        hide_index=True

    )

    download_csv(
        ranking,
        "consumption_by_meter.csv"
    )