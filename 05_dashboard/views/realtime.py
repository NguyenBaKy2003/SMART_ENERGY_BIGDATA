from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from components.data_access import (

    get_stream_runs,

    load_stream_metrics,

    load_manifest

)

from components.ui import (

    page_header,

    metric_row,

    number,

    line,

    bar,

    download_csv

)


def render(profile):

    page_header(

        "Realtime Monitoring",

        "Giám sát Apache Spark Structured Streaming"

    )

    runs = get_stream_runs(profile)

    if not runs:

        st.info(
            "Profile này chưa có Streaming Run."
        )

        return

    run_id = st.selectbox(
        "Streaming Run",
        runs
    )

    auto_refresh = st.toggle(

        "Tự động cập nhật mỗi 5 giây",

        value=True

    )

    @st.fragment(
        run_every="5s" if auto_refresh else None
    )
    def monitor():

        df = load_stream_metrics(
            profile,
            run_id
        )

        replay = load_manifest(

            profile,

            f"streaming/{run_id}/replay_manifest.json"

        )

        validation = load_manifest(

            profile,

            f"streaming/{run_id}/streaming_manifest.json"

        )

        if df.empty:

            st.info("Đang chờ Streaming Metrics...")

            return

        df["processed_at"] = pd.to_datetime(

            df["processed_at"],

            utc=True

        )

        processed = df[
            "processed_events"
        ].sum()

        weighted_latency = (

            df["mean_replay_latency_seconds"]

            * df["processed_events"]

        ).sum() / max(processed, 1)

        last = df.iloc[-1]

        last_update = last["processed_at"]

        age = (

            datetime.now(timezone.utc)

            - last_update.to_pydatetime()

        ).total_seconds()

        if age <= 15:

            st.success(
                "Có metrics mới trong 15 giây gần nhất"
            )

        elif validation.get("status") == "PASS":

            st.success(
                "Recorded Run – Validation PASS"
            )

        else:

            st.info(
                "Chưa có metrics mới gần đây"
            )

        metric_row([

            ("Processed Events", number(processed)),

            ("Micro-batches", number(len(df))),

            ("Mean Latency",
             number(weighted_latency, 3) + " s"),

            ("Active Meters – Latest",
             number(last["active_meters"]))

        ])

        metric_row([

            ("Replay Rate",

             number(

                 replay.get(
                     "actual_events_per_second"
                 ), 2

             ) + " events/s"),

            ("Late Events",

             number(df["late_events"].sum())),

            ("Last Batch",

             number(last["batch_id"])),

            ("Last Update",

             last_update.tz_convert(

                 "Asia/Ho_Chi_Minh"

             ).strftime("%H:%M:%S"))

        ])

        bar(

            df,

            "batch_id",

            "processed_events",

            "Events processed per micro-batch"

        )

        line(

            df,

            "batch_id",

            "mean_replay_latency_seconds",

            "Replay-to-processing latency"

        )

        line(

            df,

            "batch_id",

            "active_meters",

            "Active meters per batch"

        )

        st.subheader("Micro-batch History")

        st.dataframe(

            df.sort_values(
                "batch_id",
                ascending=False
            ),

            use_container_width=True,

            hide_index=True

        )

        download_csv(
            df,
            f"streaming_{run_id}.csv"
        )

    monitor()