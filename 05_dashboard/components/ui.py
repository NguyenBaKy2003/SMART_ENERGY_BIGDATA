from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


ROOT = Path(__file__).resolve().parents[1]

COLORS = [
    "#2DD4BF",
    "#60A5FA",
    "#FBBF24",
    "#A78BFA",
    "#FB7185",
    "#38BDF8"
]


def load_css():

    css = (
        ROOT / "assets" / "style.css"
    ).read_text(encoding="utf-8")

    st.markdown(
        f"<style>{css}</style>",
        unsafe_allow_html=True
    )


def number(value, decimals=0):

    if value is None or pd.isna(value):
        return "N/A"

    return f"{float(value):,.{decimals}f}"


def compact(value):

    if value is None or pd.isna(value):
        return "N/A"

    if abs(value) >= 1e9:
        return f"{value / 1e9:,.2f} B"

    if abs(value) >= 1e6:
        return f"{value / 1e6:,.2f} M"

    if abs(value) >= 1e3:
        return f"{value / 1e3:,.2f} K"

    return number(value, 2)


def page_header(title, description):

    st.title(title)

    st.caption(description)

    st.divider()


def metric_row(metrics):

    columns = st.columns(len(metrics))

    for column, metric in zip(columns, metrics):

        label, value = metric

        column.metric(label, value)


def chart(fig):

    fig.update_layout(

        template="plotly_dark",

        paper_bgcolor="#0B1220",

        plot_bgcolor="#0B1220",

        font=dict(
            color="#E5EDF5",
            size=12
        ),

        margin=dict(
            l=15,
            r=15,
            t=55,
            b=20
        ),

        legend=dict(
            orientation="h",
            y=-0.2
        ),

        colorway=COLORS

    )

    st.plotly_chart(
        fig,
        use_container_width=True
    )


def bar(df, x, y, title, color=None):

    fig = px.bar(

        df,

        x=x,

        y=y,

        color=color,

        title=title,

        color_discrete_sequence=COLORS

    )

    chart(fig)


def line(df, x, y, title, color=None):

    fig = px.line(

        df,

        x=x,

        y=y,

        color=color,

        title=title,

        color_discrete_sequence=COLORS

    )

    chart(fig)


def download_csv(df, filename):

    st.download_button(

        "Tải xuống CSV",

        df.to_csv(
            index=False
        ).encode("utf-8-sig"),

        file_name=filename,

        mime="text/csv"

    )