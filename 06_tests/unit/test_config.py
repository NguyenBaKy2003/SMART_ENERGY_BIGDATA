import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(ROOT / "03_src")
)

from common.config import (
    load_config,
    get_profile,
    expected_readings
)


def test_dev_profile():

    profile = get_profile("DEV")

    assert profile["meters"] == 20
    assert profile["days"] == 7


def test_dev_volume():

    assert expected_readings("DEV") == 6720


def test_test_volume():

    assert expected_readings("TEST") == 134400


def test_large_volume():

    assert expected_readings("LARGE") == 5760000


def test_customer_distribution():

    config = load_config()

    distribution = config[
        "simulation"
    ]["customer_distribution"]

    assert abs(
        sum(distribution.values()) - 1.0
    ) < 0.000001


def test_invalid_profile():

    with pytest.raises(ValueError):

        get_profile("INVALID")


def test_intervals():

    config = load_config()

    for profile in config["profiles"].values():

        interval = profile["interval_minutes"]

        assert 15 <= interval <= 60

        assert 1440 % interval == 0


def test_quality_rates():

    config = load_config()

    quality = config["data_quality"]

    for rate in quality.values():

        assert 0 <= rate <= 1

    assert sum(quality.values()) <= 1