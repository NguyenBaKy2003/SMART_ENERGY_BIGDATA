import streamlit as st


st.set_page_config(

    page_title="Smart Energy Analytics",

    page_icon="⚡",

    layout="wide",

    initial_sidebar_state="expanded"

)


from components.ui import load_css

from components.data_access import profile_path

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
            BIG DATA ANALYTICS PLATFORM
        </div>
        """,

        unsafe_allow_html=True

    )

    st.divider()

    profile = st.selectbox(

        "Dataset Profile",

        ["LARGE", "TEST", "DEV"]

    )

    page = st.radio(

        "Navigation",

        list(PAGES.keys())

    )

    st.divider()

    st.caption("Project 30")

    st.caption("Apache Spark 3.5.3")

    st.caption("DuckDB · Parquet · Streamlit")

    if st.button(

        "Refresh Batch Data",

        use_container_width=True

    ):

        st.cache_data.clear()

        st.rerun()


root = profile_path(profile)

if not (root / "gold").exists():

    st.error(
        f"Gold Layer chưa tồn tại: {root}"
    )

    st.stop()


try:

    PAGES[page](profile)

except FileNotFoundError as error:

    st.error(

        f"Dataset chưa tồn tại: {error}"

    )

    st.info(

        "Kiểm tra lại pipeline M07–M09 "
        "của profile đang chọn."

    )


st.divider()

st.caption(

    "SMART_ENERGY_BIGDATA | PROJECT 30 | "
    "Synthetic Electricity Analytics"

)