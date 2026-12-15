import pandas as pd
import streamlit as st
import plotly.express as px

from components.data_access import (

    query_gold,

    profile_path

)

from components.ui import (

    page_header,

    metric_row,

    compact,

    chart,

    download_csv

)


def render(profile):

    page_header(

        "Energy Saving Recommendations",

        "Mô phỏng kịch bản dịch chuyển phụ tải"

    )

    peak = query_gold(

        profile,

        "gold_cost_band",

        """
        SELECT
            customer_type,
            SUM(costed_kwh) AS peak_kwh
        FROM data
        WHERE time_band = 'PEAK'
        GROUP BY customer_type
        """

    )

    tariffs = pd.read_csv(

        profile_path(profile)

        / "reference"

        / "tariff.csv"

    )

    price = tariffs.pivot(

        index="customer_type",

        columns="time_band",

        values="price_vnd_kwh"

    ).reset_index()

    df = peak.merge(

        price,

        on="customer_type",

        how="left",

        validate="one_to_one"

    )

    shift_rate = st.slider(

        "Tỷ lệ điện năng cao điểm giả định có thể dịch chuyển (%)",

        min_value=0,

        max_value=30,

        value=10,

        step=1

    ) / 100

    df["shifted_kwh"] = (

        df["peak_kwh"] * shift_rate

    )

    df["price_difference"] = (

        df["PEAK"] - df["OFF_PEAK"]

    )

    df["potential_saving_vnd"] = (

        df["shifted_kwh"]

        * df["price_difference"]

    )

    original_cost = query_gold(

        profile,

        "gold_cost_daily",

        """
        SELECT SUM(estimated_cost_vnd) AS cost
        FROM data
        """

    ).iloc[0]["cost"]

    saving = df[
        "potential_saving_vnd"
    ].sum()

    metric_row([

        ("Shifted Energy",
         compact(df["shifted_kwh"].sum()) + " kWh"),

        ("Potential Saving",
         compact(saving) + " VND"),

        ("Estimated New Cost",
         compact(original_cost - saving) + " VND")

    ])

    fig = px.bar(

        df,

        x="customer_type",

        y="potential_saving_vnd",

        color="customer_type",

        title="Tiềm năng giảm chi phí theo nhóm khách hàng"

    )

    chart(fig)

    st.dataframe(

        df[

            [

                "customer_type",

                "peak_kwh",

                "shifted_kwh",

                "price_difference",

                "potential_saving_vnd"

            ]

        ],

        hide_index=True,

        use_container_width=True

    )

    st.subheader("Đề xuất vận hành")

    st.markdown(

        """
        **Industrial:** Xem xét dịch chuyển các
        công đoạn sản xuất có lịch vận hành linh hoạt
        sang giờ thấp điểm.

        **Commercial:** Tối ưu lịch điều hòa,
        thiết bị làm lạnh và hệ thống chiếu sáng.

        **Residential:** Ưu tiên sử dụng các thiết bị
        có thể hẹn giờ ngoài giờ cao điểm.

        **Data Quality:** Kiểm tra công tơ có
        Capacity Alert hoặc Reset lặp lại trước
        khi kết luận về mức tiêu thụ.
        """

    )

    st.warning(

        "Kịch bản giả định tổng điện năng không đổi. "
        "Chưa xét giới hạn công suất, khả năng dịch chuyển "
        "thực tế, chi phí vận hành hoặc các Spike. "
        "Kết quả chỉ dùng để hỗ trợ phân tích."

    )

    download_csv(
        df,
        "energy_saving_scenario.csv"
    )