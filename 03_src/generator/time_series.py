from datetime import timezone, timedelta

import pandas as pd


LOCAL_TZ = timezone(timedelta(hours=7))


def build_time_index(
    start_date,
    days,
    interval_minutes
):

    if not 15 <= interval_minutes <= 60:
        raise ValueError(
            "Interval must be between 15 and 60 minutes"
        )

    if 1440 % interval_minutes != 0:
        raise ValueError(
            "Interval must divide 1440"
        )

    samples_per_day = (
        1440 // interval_minutes
    )

    total_samples = (
        days * samples_per_day
    )

    timestamps = pd.date_range(
        start=start_date,
        periods=total_samples,
        freq=f"{interval_minutes}min",
        tz=LOCAL_TZ
    )

    return timestamps


def build_time_features(timestamps):

    features = pd.DataFrame({

        "local_time": timestamps,

        "event_time": timestamps.tz_convert(
            "UTC"
        ),

        "hour": (
            timestamps.hour
            + timestamps.minute / 60.0
        ),

        "day_of_week": timestamps.dayofweek,

        "day_index": (
            timestamps.normalize()
            - timestamps[0].normalize()
        ).days,

        "is_weekend": (
            timestamps.dayofweek >= 5
        )

    })

    return features


if __name__ == "__main__":

    timestamps = build_time_index(
        start_date="2026-10-01",
        days=60,
        interval_minutes=30
    )

    features = build_time_features(
        timestamps
    )

    print(features.head(10))

    print("\n===== STATISTICS =====")

    print("Samples:", len(features))

    print(
        "Weekend samples:",
        features["is_weekend"].sum()
    )

    print(
        "Start UTC:",
        features["event_time"].min()
    )

    print(
        "End UTC:",
        features["event_time"].max()
    )

    assert len(features) == 2880

    print("M03_01_TIME_SERIES_PASS")