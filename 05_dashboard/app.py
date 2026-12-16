import streamlit as st


st.set_page_config(

    page_title="Smart Energy Analytics V1.1",

    page_icon="⚡",

    layout="wide",

    initial_sidebar_state="expanded"

)


from components.ui import load_css

from components.data_access import (

    profile_path,

    available_profiles,

    get_serving_manifest

)

from views import (

    executive,

    consumption,

    zone_peak,

    tariff_cost,

    anomaly,

    realtime,

    data_quality,

    recommendations

)


load_css()


PAGES = {

    "01. Executive Overview":
        executive.render,

    "02. Consumption Analysis":
        consumption.render,

    "03. Zone & Peak Demand":
        zone_peak.render,

    "04. Tariff & Cost":
        tariff_cost.render,

    "05. Anomaly Detection":
        anomaly.render,

    "06. Realtime Monitoring":
        realtime.render,

    "07. Data Quality & ETL":
        data_quality.render,

    "08. Energy Saving":
        recommendations.render

}


with st.sidebar:

    st.markdown(

        """
        <div class="energy-brand">
            ⚡ SMART ENERGY
        </div>

        <div class="energy-subtitle">
            BIG DATA ANALYTICS PLATFORM V1.1
        </div>
        """,

        unsafe_allow_html=True

    )

    st.divider()

    # Backend selector.

    backend = st.selectbox(

        "Storage Backend",

        ["LOCAL", "HDFS"],

        index=1,

        key="storage_backend",

        format_func=lambda value: (

            "HDFS Serving – V1.1"

            if value == "HDFS"

            else "Local Storage – V1.0"

        )

    )

    profiles = available_profiles(backend)

    if not profiles:

        st.error(
            "Không có dataset đã nghiệm thu "
            "cho Backend này."
        )

        st.stop()

    profile = st.selectbox(

        "Dataset Profile",

        profiles,

        key=f"dataset_profile_{backend}"

    )

    st.divider()

    if backend == "HDFS":

        serving = get_serving_manifest(profile)

        st.success(
            "HDFS Serving Snapshot – PASS"
        )

        st.caption(

            f"Gold datasets: "
            f"{serving['dataset_count']}"

        )

        st.caption(

            f"Gold rows: "
            f"{serving['total_rows']:,}"

        )

        st.caption(

            f"Storage: "
            f"{serving['total_mib']:.4f} MiB"

        )

        st.caption(

            f"Snapshot: "
            f"{serving['run_id'][:12]}"

        )

        st.caption(
            "Source: HDFS → Local Serving"
        )

    else:

        st.info(
            "Local Storage V1.0"
        )

    st.divider()

    page = st.radio(

        "Navigation",

        list(PAGES.keys())

    )

    st.divider()

    st.caption("Project 30")

    st.caption(
        "Apache Spark 3.5.3"
    )

    st.caption(
        "Hadoop HDFS 3.3.4"
    )

    st.caption(
        "DuckDB · Parquet · Streamlit"
    )

    if st.button(

        "Refresh Batch Data",

        use_container_width=True

    ):

        st.cache_data.clear()

        st.rerun()


root = profile_path(
    profile,
    backend
)

if not (root / "gold").exists():

    st.error(
        f"Gold Layer chưa tồn tại: {root}"
    )

    st.stop()


# Explicit data lineage display.

if page == "06. Realtime Monitoring":

    st.info(
        "Nguồn dữ liệu trang này: LOCAL "
        "Structured Streaming. "
        "Streaming HDFS chưa được triển khai."
    )

elif backend == "HDFS":

    st.caption(
        "DATA SOURCE: HDFS GOLD → "
        "LOCAL SERVING SNAPSHOT → DUCKDB"
    )

else:

    st.caption(
        "DATA SOURCE: LOCAL GOLD V1.0"
    )


try:

    PAGES[page](profile)

except FileNotFoundError as error:

    st.error(

        f"Dataset chưa tồn tại: {error}"

    )

    st.info(

        "Kiểm tra Serving Export "
        "hoặc pipeline của profile đang chọn."

    )


st.divider()

st.caption(

    "SMART_ENERGY_BIGDATA V1.1 | "
    "PROJECT 30 | "
    "Synthetic Electricity Analytics"

)