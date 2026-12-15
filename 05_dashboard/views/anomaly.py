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

        "Anomaly Detection",

        "Giám sát bất thường và đánh giá "
        "thuật toán bằng Ground Truth"

    )

    metrics = query_gold(

        profile,

        "gold_anomaly_metrics"

    )

    capacity = metrics.loc[

        metrics["detector"] == "CAPACITY_SPIKE"

    ].iloc[0]

    metric_row([

        ("Capacity Alerts",
         number(capacity["tp"] + capacity["fp"])),

        ("Precision",
         number(capacity["precision"] * 100, 2) + "%"),

        ("Recall",
         number(capacity["recall"] * 100, 2) + "%"),

        ("F1-score",
         number(capacity["f1_score"] * 100, 2) + "%")

    ])

    comparison = metrics.melt(

        id_vars=["detector"],

        value_vars=[
            "precision",
            "recall",
            "f1_score"
        ],

        var_name="metric",

        value_name="score"

    )

    comparison["score"] *= 100

    fig = px.bar(

        comparison,

        x="detector",

        y="score",

        color="metric",

        barmode="group",

        title="So sánh hiệu quả thuật toán"

    )

    chart(fig)

    detector = st.selectbox(

        "Confusion Matrix",

        metrics["detector"].tolist()

    )

    selected = metrics.loc[

        metrics["detector"] == detector

    ].iloc[0]

    matrix = [

        [selected["tp"], selected["fn"]],

        [selected["fp"], selected["tn"]]

    ]

    fig = px.imshow(

        matrix,

        x=["Predicted Positive", "Predicted Negative"],

        y=["Actual Positive", "Actual Negative"],

        text_auto=True,

        aspect="auto",

        color_continuous_scale="Teal",

        title=detector

    )

    chart(fig)

    daily = query_gold(

        profile,

        "gold_anomaly_daily",

        """
        SELECT
            event_date,
            SUM(capacity_alerts) AS capacity_alerts,
            SUM(statistical_alerts) AS statistical_alerts,
            SUM(reset_events) AS reset_events,
            SUM(gap_events) AS gap_events
        FROM data
        GROUP BY event_date
        ORDER BY event_date
        """

    )

    line(

        daily,

        "event_date",

        [
            "capacity_alerts",
            "statistical_alerts"
        ],

        "Xu hướng cảnh báo theo ngày"

    )

    zone = st.selectbox(

        "Khu vực cần kiểm tra",

        ["ALL"] + [
            f"ZONE_{i:02d}"
            for i in range(1, 11)
        ]

    )

    alert_mode = st.selectbox(

        "Loại cảnh báo",

        ["Capacity", "Statistical", "Reset", "Gap"]

    )

    flags = {

        "Capacity": "capacity_alert",

        "Statistical": "statistical_alert",

        "Reset": "is_reset",

        "Gap": "is_gap"

    }

    flag = flags[alert_mode]

    sql = f"""

        SELECT
            meter_id,
            zone_id,
            customer_type,
            event_time,
            average_kw,
            capacity_kw,
            anomaly_type,
            zscore
        FROM data
        WHERE {flag} = TRUE

    """

    params = []

    if zone != "ALL":

        sql += " AND zone_id = ?"

        params.append(zone)

    sql += " ORDER BY event_time DESC LIMIT 500"

    alerts = query_gold(

        profile,

        "gold_anomaly_events",

        sql,

        params

    )

    st.subheader("Danh sách cảnh báo – tối đa 500 dòng")

    st.dataframe(

        alerts,

        use_container_width=True,

        hide_index=True

    )

    download_csv(
        alerts,
        "anomaly_alerts.csv"
    )

    st.caption(

        "Capacity Alert được ưu tiên cho vận hành. "
        "Statistical Alert dùng để khảo sát bổ sung. "
        "Cảnh báo không phải kết luận gian lận điện."

    )