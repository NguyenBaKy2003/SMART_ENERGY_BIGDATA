import argparse 
import sys
from pathlib import Path

import numpy as np
import pandas as pd

SRC_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(SRC_ROOT))

from common.config import (
    load_config,
    get_profile,
    get_data_path
)

def generate_meters(profile_name):
    config = load_config()

    profile= get_profile(profile_name) 

    meter_count = profile["meters"]

    zone_count= config["simulation"]["zones"]

    seed= config["project"]["random_seed"]

    rng= np.random.default_rng(seed)

    residential_count= int(
        meter_count *0.60
    )
    commercial_count= int(
        meter_count * 0.25
    )

    industrial_count= (
        meter_count
        - residential_count
        - commercial_count
    )

    customer_types= np.array(
        ["RESIDENTIAL"]* residential_count
        + ["COMMERCIAL"]* commercial_count
        + ["INDUSTRIAL"] * industrial_count
    )
    rng.shuffle(customer_types)

    meter_ids= [
        f"METER_{i:05d}"
        for i in range(1, meter_count+1)
    ]

    zone_numbers=(
        np.arange(meter_count)% zone_count
    )+1

    rng.shuffle(zone_numbers)

    zone_ids= [
        f"ZONE_{zone:02d}"
        for zone in zone_numbers
    ]

    capacities= np.zeros(meter_count)

    ranges= {
        "RESIDENTIAL": (3,12),
        "COMMERCIAL": (15,60),
        "INDUSTRIAL":(80, 300)
    }

    for customer_type, limits in ranges.items():

        mask = customer_types== customer_type

        capacities[mask] = rng.uniform(
            limits[0],
            limits[1],
            size=int(mask.sum())
        )

    meters= pd.DataFrame({
        "meter_id": meter_ids,
        "zone_id":zone_ids,
        "customer_type": customer_types,
        "capacity_kw": capacities.round(2)
    })
    return meters


def generate_tariffs():

    tariff_config = {

        "RESIDENTIAL": {
            "OFF_PEAK": 1800,
            "NORMAL": 2500,
            "PEAK": 3500
        },

        "COMMERCIAL": {
            "OFF_PEAK": 1500,
            "NORMAL": 2700,
            "PEAK": 4500
        },

        "INDUSTRIAL": {
            "OFF_PEAK": 1200,
            "NORMAL": 2000,
            "PEAK": 3200
        }
    }

    rows = []

    for customer_type, prices in tariff_config.items():

        for time_band, price in prices.items():

            rows.append({

                "customer_type": customer_type,

                "time_band": time_band,

                "price_vnd_kwh": price

            })

    return pd.DataFrame(rows)


def validate_reference(
    meters,
    tariffs,
    profile_name
):

    profile = get_profile(profile_name)

    config = load_config()

    expected_meters = profile["meters"]

    expected_zones = config[
        "simulation"
    ]["zones"]

    assert len(meters) == expected_meters

    assert meters["meter_id"].is_unique

    assert meters["meter_id"].notna().all()

    assert meters["capacity_kw"].gt(0).all()

    assert meters["zone_id"].nunique() == (
        min(expected_zones, expected_meters)
    )

    assert len(tariffs) == 9

    assert not tariffs.duplicated(
        ["customer_type", "time_band"]
    ).any()

    assert tariffs["price_vnd_kwh"].gt(0).all()

    print("[PASS] Meter row count")
    print("[PASS] Unique meter ID")
    print("[PASS] Positive capacity")
    print("[PASS] Zone distribution")
    print("[PASS] Tariff row count")
    print("[PASS] Unique tariff key")
    print("[PASS] Positive tariff price")

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        default="DEV",
        choices=list(load_config()["profiles"].keys())
    )

    args = parser.parse_args()

    profile_name = args.profile

    print("=" * 60)
    print("SMART ENERGY - REFERENCE DATA GENERATOR")
    print("=" * 60)

    print("Profile:", profile_name)

    meters = generate_meters(profile_name)

    tariffs = generate_tariffs()

    validate_reference(
        meters,
        tariffs,
        profile_name
    )

    output_dir = (
        get_data_path(profile_name)
        / "reference"
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    meter_path = output_dir / "meter.csv"

    tariff_path = output_dir / "tariff.csv"

    meters.to_csv(
        meter_path,
        index=False,
        encoding="utf-8"
    )

    tariffs.to_csv(
        tariff_path,
        index=False,
        encoding="utf-8"
    )

    print("\n===== METER SUMMARY =====")

    print(
        meters.groupby("customer_type")
        .agg(
            meters=("meter_id", "count"),
            min_capacity=("capacity_kw", "min"),
            max_capacity=("capacity_kw", "max"),
            avg_capacity=("capacity_kw", "mean")
        )
        .round(2)
        .to_string()
    )

    print("\n===== ZONE SUMMARY =====")

    print(
        meters.groupby("zone_id")
        .size()
        .to_string()
    )

    print("\n===== TARIFF SUMMARY =====")

    print(
        tariffs.to_string(index=False)
    )

    print("\n===== OUTPUT =====")

    print("Meter:", meter_path)

    print("Tariff:", tariff_path)

    print("\nM02_REFERENCE_PASS")


if __name__ == "__main__":

    main()
