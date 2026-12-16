import json

from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st


ROOT = Path(__file__).resolve().parents[2]

DATA_ROOT = ROOT / "04_data"

SERVING_ROOT = DATA_ROOT / "serving_hdfs"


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


HDFS_MANIFEST_MAP = {

    "manifest.json":
        "generator_manifest.json",

    "bronze/manifest.json":
        "bronze_manifest.json",

    "silver/quality_manifest.json":
        "quality_manifest.json",

    "silver/consumption_manifest.json":
        "consumption_manifest.json",

    "gold/aggregation_manifest.json":
        "aggregation_manifest.json",

    "gold/cost_manifest.json":
        "cost_manifest.json",

    "gold/anomaly_manifest.json":
        "anomaly_manifest.json"

}


def get_backend():

    return st.session_state.get(
        "storage_backend",
        "LOCAL"
    )


def available_profiles(backend):

    if backend == "LOCAL":

        return ["LARGE", "TEST", "DEV"]

    if backend != "HDFS":

        raise ValueError(
            f"Unknown backend: {backend}"
        )

    profiles = []

    if not SERVING_ROOT.exists():

        return profiles

    for folder in SERVING_ROOT.iterdir():

        if not folder.is_dir():
            continue

        if folder.name.startswith("."):
            continue

        manifest_path = (

            folder
            / "manifests"
            / "serving_manifest.json"

        )

        if not manifest_path.is_file():
            continue

        manifest = json.loads(

            manifest_path.read_text(
                encoding="utf-8-sig"
            )

        )

        if (

            manifest.get("status") == "PASS"

            and manifest.get("profile") == folder.name

            and manifest.get("dataset_count") == 13

            and (folder / "gold").is_dir()

        ):

            profiles.append(folder.name)

    return sorted(
        profiles,
        key=lambda name: (name != "LARGE", name)
    )


def profile_path(profile="LARGE", backend=None):

    backend = backend or get_backend()

    if (

        not isinstance(profile, str)

        or not profile

        or not profile.replace("_", "").isalnum()

    ):

        raise ValueError("Invalid profile")

    if backend == "LOCAL":

        return DATA_ROOT / profile

    if backend == "HDFS":

        return SERVING_ROOT / profile

    raise ValueError(
        f"Unknown backend: {backend}"
    )


def get_serving_manifest(profile):

    path = (

        profile_path(profile, "HDFS")

        / "manifests"

        / "serving_manifest.json"

    )

    if not path.is_file():

        raise FileNotFoundError(path)

    manifest = json.loads(

        path.read_text(
            encoding="utf-8-sig"
        )

    )

    if (

        manifest.get("status") != "PASS"

        or manifest.get("profile") != profile

    ):

        raise RuntimeError(
            "Serving snapshot is not accepted"
        )

    return manifest


@st.cache_data(ttl=60, show_spinner=False)
def _query_gold_cached(

    backend,

    snapshot_id,

    profile,

    dataset,

    sql,

    params

):

    folder = (

        profile_path(profile, backend)

        / "gold"

        / dataset

    )

    files = list(
        folder.glob("*.parquet")
    )

    if not files:

        raise FileNotFoundError(folder)

    pattern = (
        folder / "*.parquet"
    ).as_posix()

    con = duckdb.connect()

    try:

        con.execute(
            "SET TimeZone = 'UTC'"
        )

        con.read_parquet(
            pattern
        ).create_view("data")

        return con.execute(
            sql,
            params or []
        ).fetchdf()

    finally:

        con.close()


def query_gold(

    profile,

    dataset,

    sql="SELECT * FROM data",

    params=None

):

    if dataset not in GOLD_TABLES:

        raise ValueError(
            "Unknown Gold dataset"
        )

    backend = get_backend()

    snapshot_id = "LOCAL"

    if backend == "HDFS":

        snapshot_id = get_serving_manifest(
            profile
        )["run_id"]

    return _query_gold_cached(

        backend,

        snapshot_id,

        profile,

        dataset,

        sql,

        params

    )


def load_manifest(profile, relative_path):

    relative_path = str(
        relative_path
    ).replace("\\", "/")

    # Streaming is still LOCAL in V1.1.

    if relative_path.startswith("streaming/"):

        path = (

            profile_path(profile, "LOCAL")

            / relative_path

        )

    elif get_backend() == "HDFS":

        filename = HDFS_MANIFEST_MAP.get(
            relative_path
        )

        if filename is None:

            return {}

        path = (

            profile_path(profile, "HDFS")

            / "manifests"

            / filename

        )

    else:

        path = (

            profile_path(profile, "LOCAL")

            / relative_path

        )

    if not path.exists():

        return {}

    return json.loads(

        path.read_text(
            encoding="utf-8-sig"
        )

    )


def get_stream_runs(profile):

    folder = (

        profile_path(profile, "LOCAL")

        / "streaming"

    )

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

        profile_path(profile, "LOCAL")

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