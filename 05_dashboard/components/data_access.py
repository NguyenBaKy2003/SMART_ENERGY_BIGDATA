import json

from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st


ROOT = Path(__file__).resolve().parents[2]

DATA_ROOT = ROOT / "04_data"


GOLD_TABLES = {

    "gold_daily",
    "gold_zone_daily",
    "gold_customer_daily",
    "gold_meter_daily",
    "gold_zone_interval",
    "gold_zone_peak",

    "gold_cost_daily",
    "gold_cost_zone",
    "gold_cost_customer",
    "gold_cost_band",

    "gold_anomaly_events",
    "gold_anomaly_daily",
    "gold_anomaly_metrics"

}


def profile_path(profile="LARGE"):

    if profile not in {"DEV", "TEST", "LARGE"}:
        raise ValueError("Invalid profile")

    return DATA_ROOT / profile


@st.cache_data(ttl=60, show_spinner=False)
def query_gold(
    profile,
    dataset,
    sql="SELECT * FROM data",
    params=None
):

    if dataset not in GOLD_TABLES:
        raise ValueError("Unknown Gold dataset")

    folder = (
        profile_path(profile)
        / "gold"
        / dataset
    )

    files = list(folder.glob("*.parquet"))

    if not files:
        raise FileNotFoundError(folder)

    pattern = (folder / "*.parquet").as_posix()

    con = duckdb.connect()

    try:

        con.execute("SET TimeZone = 'UTC'")

        con.read_parquet(
            pattern
        ).create_view("data")

        return con.execute(
            sql,
            params or []
        ).fetchdf()

    finally:

        con.close()


def load_manifest(profile, relative_path):

    path = profile_path(profile) / relative_path

    if not path.exists():
        return {}

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def get_stream_runs(profile):

    folder = profile_path(profile) / "streaming"

    if not folder.exists():
        return []

    return sorted(
        [
            path.name
            for path in folder.iterdir()
            if path.is_dir()
            and (path / "inbox").exists()
        ],
        reverse=True
    )


def load_stream_metrics(profile, run_id):

    folder = (
        profile_path(profile)
        / "streaming"
        / run_id
        / "metrics"
    )

    records = []

    for path in sorted(
        folder.glob("batch_*.json")
    ):

        try:

            records.append(
                json.loads(
                    path.read_text(
                        encoding="utf-8"
                    )
                )
            )

        except (OSError, json.JSONDecodeError):
            continue

    if not records:
        return pd.DataFrame()

    return pd.DataFrame(
        records
    ).sort_values("batch_id")