import numpy as np


def power_to_energy(
    power_kw,
    interval_minutes
):

    interval_hours = (
        interval_minutes / 60.0
    )

    return power_kw * interval_hours


def cumulative_energy(
    energy_kwh,
    initial_kwh
):

    energy_kwh = np.asarray(
        energy_kwh,
        dtype=np.float64
    )

    return (

        initial_kwh

        + np.cumsum(energy_kwh)

    )


def apply_meter_resets(
    energy_kwh,
    reset_positions,
    initial_kwh
):

    energy_kwh = np.asarray(
        energy_kwh,
        dtype=np.float64
    )

    totals = cumulative_energy(

        energy_kwh,

        initial_kwh
    )

    positions = np.sort(
        reset_positions
    )

    for position in positions:

        if position <= 0:

            raise ValueError(
                "Cannot reset the first reading"
            )

        # Start a new counter segment at zero.

        offset = totals[position]

        totals[position:] -= offset

    return np.maximum(totals, 0)
if __name__ == "__main__":

    energy = np.array([

        0.0,

        2.0,

        3.0,

        1.0,

        2.0,

        2.0

    ])

    totals = cumulative_energy(

        energy,

        100
    )

    reset_totals = apply_meter_resets(

        energy,

        [3],

        100
    )

    print("Normal:", totals)

    print("Reset:", reset_totals)

    assert np.allclose(

        totals,

        [100, 102, 105, 106, 108, 110]
    )

    assert np.allclose(

        reset_totals,

        [100, 102, 105, 0, 2, 4]
    )

    assert np.all(reset_totals >= 0)

    print("M03_03_ENERGY_ENGINE_PASS")