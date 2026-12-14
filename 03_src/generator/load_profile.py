import numpy as np


def gaussian(x, mean, sigma):

    return np.exp(
        -0.5 * ((x - mean) / sigma) ** 2
    )


def residential_load(hours):

    morning_peak = (
        0.40 * gaussian(hours, 7, 1.5)
    )

    evening_peak = (
        0.65 * gaussian(hours, 19, 2.0)
    )

    base_load = 0.15

    return (
        base_load
        + morning_peak
        + evening_peak
    )


def commercial_load(hours):

    morning_peak = (
        0.60 * gaussian(hours, 10, 2.5)
    )

    afternoon_peak = (
        0.55 * gaussian(hours, 15, 2.5)
    )

    return (
        0.10
        + morning_peak
        + afternoon_peak
    )


def industrial_load(hours):

    production_load = (
        0.20 * gaussian(hours, 13, 5.0)
    )

    return 0.55 + production_load

def generate_power(
    customer_type,
    capacity_kw,
    features,
    hot_days,
    rng
):

    hours = features["hour"].to_numpy()

    is_weekend = (
        features["is_weekend"].to_numpy()
    )

    day_index = (
        features["day_index"].to_numpy()
    )

    if customer_type == "RESIDENTIAL":

        load = residential_load(hours)

        weekend_factor = np.where(
            is_weekend,
            1.10,
            1.0
        )

        hot_multiplier = 1.25

    elif customer_type == "COMMERCIAL":

        load = commercial_load(hours)

        weekend_factor = np.where(
            is_weekend,
            0.60,
            1.0
        )

        hot_multiplier = 1.15

    elif customer_type == "INDUSTRIAL":

        load = industrial_load(hours)

        weekend_factor = np.where(
            is_weekend,
            0.85,
            1.0
        )

        hot_multiplier = 1.08

    else:

        raise ValueError(
            f"Unknown customer type: {customer_type}"
        )

    hot_factor = np.where(

        np.isin(
            day_index,
            hot_days
        ),

        hot_multiplier,

        1.0
    )

    noise = rng.normal(

        loc=1.0,

        scale=0.08,

        size=len(hours)
    )

    power = (

        capacity_kw

        * load

        * weekend_factor

        * hot_factor

        * noise
    )

    return np.clip(

        power,

        0.01,

        capacity_kw * 0.98
    )
if __name__ == "__main__":

    hours = np.arange(0, 24, 0.5)

    for name, function in [

        ("RESIDENTIAL", residential_load),

        ("COMMERCIAL", commercial_load),

        ("INDUSTRIAL", industrial_load)

    ]:

        load = function(hours)

        print(f"\n===== {name} =====")

        print("Min:", round(load.min(), 3))

        print("Max:", round(load.max(), 3))

        print(
            "Peak hour:",
            hours[np.argmax(load)]
        )

        assert len(load) == 48

        assert np.all(load > 0)

    print("\nM03_02_LOAD_PROFILE_PASS")