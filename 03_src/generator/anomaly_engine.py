import numpy as np


ANOMALY_CODES = {

    "NORMAL": 0,

    "MISSING": 1,

    "DUPLICATE": 2,

    "RESET": 3,

    "SPIKE": 4,

    "LATE": 5

}


def build_anomaly_plan(
    meter_count,
    samples_per_meter,
    rates,
    rng
):

    total = (
        meter_count * samples_per_meter
    )

    labels = np.zeros(

        total,

        dtype=np.uint8
    )

    all_positions = np.arange(total)

    # Preserve the first reading of every meter.

    eligible = all_positions[

        all_positions % samples_per_meter != 0

    ]

    rng.shuffle(eligible)

    cursor = 0

    summary = {}

    for name in [

        "MISSING",

        "DUPLICATE",

        "RESET",

        "SPIKE",

        "LATE"

    ]:

        rate = rates[
            f"{name.lower()}_rate"
        ]

        count = int(
            round(total * rate)
        )

        if cursor + count > len(eligible):

            raise ValueError(
                "Too many anomaly events"
            )

        positions = eligible[

            cursor:cursor + count

        ]

        labels[positions] = (

            ANOMALY_CODES[name]

        )

        cursor += count

        summary[name] = count

    return labels, summary
if __name__ == "__main__":

    rng = np.random.default_rng(42)

    rates = {

        "missing_rate": 0.01,

        "duplicate_rate": 0.01,

        "reset_rate": 0.005,

        "spike_rate": 0.005,

        "late_rate": 0.02

    }

    labels, summary = build_anomaly_plan(

        meter_count=20,

        samples_per_meter=336,

        rates=rates,

        rng=rng
    )

    print("Total:", len(labels))

    print("Summary:", summary)

    print(
        "Memory bytes:",
        labels.nbytes
    )

    assert len(labels) == 6720

    assert summary["MISSING"] == 67

    assert summary["DUPLICATE"] == 67

    assert summary["RESET"] == 34

    assert summary["SPIKE"] == 34

    assert summary["LATE"] == 134

    assert np.count_nonzero(labels) == (
        sum(summary.values())
    )

    print("M03_04_ANOMALY_PLAN_PASS")