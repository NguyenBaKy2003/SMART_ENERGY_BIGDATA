from pathlib import Path

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[2]

CONFIG_PATH = (
    PROJECT_ROOT
    / "02_config"
    / "profiles"
    / "profiles.yaml"
)


def load_config():

    with open(
        CONFIG_PATH,
        "r",
        encoding="utf-8-sig"
    ) as file:

        config = yaml.safe_load(file)

    return config


def get_profile(profile_name):

    config = load_config()

    profile_name = profile_name.upper()

    if profile_name not in config["profiles"]:

        raise ValueError(
            f"Unknown profile: {profile_name}"
        )

    profile = config["profiles"][profile_name]

    return profile


def expected_readings(profile_name):

    profile = get_profile(profile_name)

    meters = profile["meters"]

    days = profile["days"]

    interval = profile["interval_minutes"]

    readings_per_day = 1440 // interval

    return meters * days * readings_per_day


def get_data_path(profile_name):

    path = (
        PROJECT_ROOT
        / "04_data"
        / profile_name.upper()
    )

    path.mkdir(
        parents=True,
        exist_ok=True
    )

    return path