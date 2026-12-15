import pandas as pd
import streamlit as st

from components.data_access import query_gold

from components.ui import (
    page_header,
    metric_row,
    compact,
    number,
    bar,
    line,
    download_csv
)


def render(profile):

    page_header(

        "Tariff & Cost Analysis",

        "Phân tích chi phí điện ước tính "
        "theo khung giờ và loại khách hàng"

    )

    df = query_gold(

        profile,

        "gold_cost_band"

    )

    df["tariff_date"] = pd.to_datetime(
        df["tariff_date"]
    ).dt.date

    dates = st.date_input(

        "Khoảng thời gian tính chi phí",

        value=(
            df["tariff_date"].min(),
            df["tariff_date"].max()
        ),

        min_value=df["tariff_date"].min(),

        max_value=df["tariff_date"].max()

    )

    if len(dates) != 2:
        return

    df = df[

        df["tariff_date"].between(
            dates[0], dates[1]
        )

    ]

    energy = df["costed_kwh"].sum()

    cost = df["estimated_cost_vnd"].sum()

    peak_cost = df.loc[

        df["time_band"] == "PEAK",

        "estimated_cost_vnd"

    ].sum()

    metric_row([

        ("Estimated Cost", compact(cost) + " VND"),

        ("Costed Energy", compact(energy) + " kWh"),

        ("Average Price",
         number(cost / energy, 0) + " VND/kWh"
         if energy else "N/A"),

        ("Peak Cost", compact(peak_cost) + " VND")

    ])

    band = df.groupby(

        "time_band",

        as_index=False

    )[

        ["costed_kwh", "estimated_cost_vnd"]

    ].sum()

    left, right = st.columns(2)

    with left:

        bar(

            band,

            "time_band",

            "costed_kwh",

            "Điện năng theo khung giờ"

        )

    with right:

        bar(

            band,

            "time_band",

            "estimated_cost_vnd",

            "Chi phí theo khung giờ"

        )

    daily = df.groupby(

        ["tariff_date", "customer_type"],

        as_index=False

    )["estimated_cost_vnd"].sum()

    line(

        daily,

        "tariff_date",

        "estimated_cost_vnd",

        "Xu hướng chi phí theo ngày",

        color="customer_type"

    )

    customer = df.groupby(

        ["customer_type", "time_band"],

        as_index=False

    )[

        ["costed_kwh", "estimated_cost_vnd"]

    ].sum()

    st.dataframe(

        customer,

        use_container_width=True,

        hide_index=True

    )

    download_csv(
        customer,
        "estimated_electricity_cost.csv"
    )

    st.warning(

        "Biểu giá mô phỏng. Không sử dụng "
        "để phát hành hóa đơn điện thực tế."

    )