"""Shared implementation used by V2."""

import argparse
import sys
from pathlib import Path
import numpy as np
import pandas as pd
SRC_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SRC_ROOT))
from common.config import load_config, get_profile, get_data_path

def generate_tariffs():
    tariff_config = {'RESIDENTIAL': {'OFF_PEAK': 1800, 'NORMAL': 2500, 'PEAK': 3500}, 'COMMERCIAL': {'OFF_PEAK': 1500, 'NORMAL': 2700, 'PEAK': 4500}, 'INDUSTRIAL': {'OFF_PEAK': 1200, 'NORMAL': 2000, 'PEAK': 3200}}
    rows = []
    for customer_type, prices in tariff_config.items():
        for time_band, price in prices.items():
            rows.append({'customer_type': customer_type, 'time_band': time_band, 'price_vnd_kwh': price})
    return pd.DataFrame(rows)
