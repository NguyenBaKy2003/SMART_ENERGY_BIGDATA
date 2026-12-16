import pandas as pd
import streamlit as st
import plotly.express as px

from components.data_access import (
    query_gold,
    profile_path,
    get_backend
)

from components.ui import (
    page_header,
    metric_row,
    compact,
    chart,
    download_csv
)


def render(profile):

    backend = get_backend()

    page_header(

        "Energy Saving Recommendations",

        "Mô phỏng kịch bản dịch chuyển phụ tải"

    )

    st.caption(

        f"Storage Backend: {backend} | "
        f"Dataset Profile: {profile}"

    )

    # =====================================================
    # 01. LOAD PEAK CONSUMPTION
    # =====================================================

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

    if peak.empty:

        st.warning(
            "Không có dữ liệu điện năng cao điểm."
        )

        return

    # =====================================================
    # 02. LOAD TARIFF REFERENCE
    # =====================================================

    tariff_path = (

        profile_path(profile)

        / "reference"

        / "tariff.csv"

    )

    if not tariff_path.is_file():

        st.error(

            f"Không tìm thấy Tariff Reference: "
            f"{tariff_path}"

        )

        return

    tariffs = pd.read_csv(tariff_path)

    required_columns = {

        "customer_type",

        "time_band",

        "price_vnd_kwh"

    }

    if not required_columns.issubset(

        tariffs.columns

    ):

        st.error(
            "Tariff Reference không đúng schema."
        )

        return

    # =====================================================
    # 03. TARIFF VALIDATION
    # =====================================================

    duplicate_keys = tariffs.duplicated(

        subset=[

            "customer_type",

            "time_band"

        ]

    ).sum()

    if duplicate_keys > 0:

        st.error(

            f"Phát hiện {duplicate_keys} "
            "biểu giá bị trùng khóa."

        )

        return

    tariffs["price_vnd_kwh"] = pd.to_numeric(

        tariffs["price_vnd_kwh"],

        errors="coerce"

    )

    if (

        tariffs["price_vnd_kwh"].isna().any()

        or (tariffs["price_vnd_kwh"] <= 0).any()

        or tariffs[
            "price_vnd_kwh"
        ].isin([
            float("inf"),
            float("-inf")
        ]).any()

    ):

        st.error(
            "Tariff Reference có giá không hợp lệ."
        )

        return

    price = tariffs.pivot(

        index="customer_type",

        columns="time_band",

        values="price_vnd_kwh"

    ).reset_index()

    required_bands = {

        "PEAK",

        "OFF_PEAK",

        "NORMAL"

    }

    if not required_bands.issubset(

        price.columns

    ):

        st.error(
            "Tariff Reference thiếu khung giờ."
        )

        return

    # =====================================================
    # 04. JOIN CONSUMPTION AND TARIFF
    # =====================================================

    df = peak.merge(

        price,

        on="customer_type",

        how="left",

        validate="one_to_one"

    )

    if df[

        ["PEAK", "OFF_PEAK", "NORMAL"]

    ].isna().any().any():

        st.error(
            "Thiếu biểu giá cho nhóm khách hàng."
        )

        return

    if (df["PEAK"] < df["OFF_PEAK"]).any():

        st.error(
            "Giá cao điểm nhỏ hơn giá thấp điểm. "
            "Kiểm tra lại biểu giá mô phỏng."
        )

        return

    st.success(

        f"Tariff Reference — PASS | "

        f"{len(tariffs)} tariff rules | "

        f"{df['customer_type'].nunique()} customer types"

    )

    # =====================================================
    # 05. SCENARIO CONFIGURATION
    # =====================================================

    st.subheader("Scenario Configuration")

    shift_rate_pct = st.slider(

        "Tỷ lệ điện năng cao điểm giả định "
        "có thể dịch chuyển (%)",

        min_value=0,

        max_value=30,

        value=10,

        step=1

    )

    shift_rate = shift_rate_pct / 100

    # =====================================================
    # 06. CALCULATE POTENTIAL SAVINGS
    # =====================================================

    df["shifted_kwh"] = (

        df["peak_kwh"]

        * shift_rate

    )

    df["price_difference"] = (

        df["PEAK"]

        - df["OFF_PEAK"]

    )

    df["original_peak_cost_vnd"] = (

        df["peak_kwh"]

        * df["PEAK"]

    )

    df["potential_saving_vnd"] = (

        df["shifted_kwh"]

        * df["price_difference"]

    )

    df["remaining_peak_kwh"] = (

        df["peak_kwh"]

        - df["shifted_kwh"]

    )

    # =====================================================
    # 07. LOAD ORIGINAL COST
    # =====================================================

    original = query_gold(

        profile,

        "gold_cost_daily",

        """
        SELECT
            SUM(estimated_cost_vnd) AS cost,
            SUM(costed_kwh) AS energy
        FROM data
        """

    ).iloc[0]

    original_cost = original["cost"]

    total_energy = original["energy"]

    if (

        pd.isna(original_cost)

        or original_cost <= 0

        or pd.isna(total_energy)

        or total_energy <= 0

    ):

        st.error(
            "Không đủ dữ liệu để tính kịch bản tiết kiệm."
        )

        return

    saving = df[
        "potential_saving_vnd"
    ].sum()

    shifted_energy = df[
        "shifted_kwh"
    ].sum()

    new_cost = (

        original_cost - saving

    )

    saving_rate = (

        saving / original_cost * 100

    )

    original_weighted_price = (

        original_cost / total_energy

    )

    new_weighted_price = (

        new_cost / total_energy

    )

    if saving < 0 or new_cost < 0:

        st.error(
            "Kết quả mô phỏng không hợp lệ."
        )

        return

    # =====================================================
    # 08. EXECUTIVE KPI
    # =====================================================

    st.divider()

    st.subheader("Estimated Scenario Results")

    metric_row([

        (
            "Shifted Energy",

            compact(shifted_energy) + " kWh"
        ),

        (
            "Potential Saving",

            compact(saving) + " VND"
        ),

        (
            "Estimated New Cost",

            compact(new_cost) + " VND"
        )

    ])

    metric_row([

        (
            "Original Cost",

            compact(original_cost) + " VND"
        ),

        (
            "Saving Rate",

            f"{saving_rate:.2f}%"
        ),

        (
            "Shift Rate",

            f"{shift_rate_pct}%"
        )

    ])

    metric_row([

        (
            "Original Average Price",

            f"{original_weighted_price:,.2f} VND/kWh"
        ),

        (
            "New Average Price",

            f"{new_weighted_price:,.2f} VND/kWh"
        )

    ])

    # =====================================================
    # 09. COST COMPARISON
    # =====================================================

    comparison = pd.DataFrame({

        "scenario": [

            "Original Cost",

            "Estimated New Cost"

        ],

        "cost_vnd": [

            original_cost,

            new_cost

        ]

    })

    fig_cost = px.bar(

        comparison,

        x="scenario",

        y="cost_vnd",

        color="scenario",

        title="So sánh chi phí trước và sau dịch chuyển"

    )

    chart(fig_cost)

    # =====================================================
    # 10. SAVINGS BY CUSTOMER TYPE
    # =====================================================

    fig_saving = px.bar(

        df,

        x="customer_type",

        y="potential_saving_vnd",

        color="customer_type",

        title="Tiềm năng giảm chi phí theo nhóm khách hàng"

    )

    chart(fig_saving)

    fig_energy = px.bar(

        df,

        x="customer_type",

        y=[

            "remaining_peak_kwh",

            "shifted_kwh"

        ],

        barmode="stack",

        title="Phân bổ điện năng cao điểm sau mô phỏng"

    )

    chart(fig_energy)

    # =====================================================
    # 11. SCENARIO DETAILS
    # =====================================================

    st.subheader("Scenario Details")

    display_columns = [

        "customer_type",

        "peak_kwh",

        "shifted_kwh",

        "remaining_peak_kwh",

        "PEAK",

        "OFF_PEAK",

        "price_difference",

        "potential_saving_vnd"

    ]

    st.dataframe(

        df[display_columns],

        hide_index=True,

        use_container_width=True

    )

    # =====================================================
    # 12. OPERATIONAL RECOMMENDATIONS
    # =====================================================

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

        **Peak Management:** Đánh giá công suất
        đồng thời của khu vực trước khi dịch chuyển
        phụ tải sang một khung giờ khác.
        """

    )

    st.warning(

        "Đây là kịch bản mô phỏng, giả định tổng "
        "điện năng không đổi. Chưa xét giới hạn "
        "công suất, khả năng dịch chuyển thực tế, "
        "chi phí vận hành và ảnh hưởng của Spike. "
        "Biểu giá là dữ liệu giả lập, "
        "không sử dụng để xuất hóa đơn thực tế."

    )

    # =====================================================
    # 13. CSV EXPORT
    # =====================================================

    export_df = df.copy()

    export_df["storage_backend"] = backend

    export_df["profile"] = profile

    export_df["shift_rate_pct"] = shift_rate_pct

    download_csv(

        export_df,

        f"energy_saving_{backend}_{profile}_"
        f"{shift_rate_pct}pct.csv"

    )