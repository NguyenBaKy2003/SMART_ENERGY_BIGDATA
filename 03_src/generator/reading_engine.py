"""Shared implementation used by V2."""

import argparse
import json
import sys
import time
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
SRC_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SRC_ROOT))
from common.config import load_config, get_profile, get_data_path
from generator.time_series import build_time_index, build_time_features
from generator.load_profile import generate_power
from generator.energy_engine import power_to_energy, apply_meter_resets
from generator.anomaly_engine import ANOMALY_CODES, build_anomaly_plan
READING_SCHEMA = pa.schema([('event_id', pa.int64()), ('meter_id', pa.string()), ('event_time', pa.timestamp('us', tz='UTC')), ('ingest_time', pa.timestamp('us', tz='UTC')), ('kwh_total', pa.float64())])
ANOMALY_SCHEMA = pa.schema([('event_id', pa.int64()), ('meter_id', pa.string()), ('start', pa.timestamp('us', tz='UTC')), ('end', pa.timestamp('us', tz='UTC')), ('type', pa.string())])
CODE_TO_NAME = {value: key for key, value in ANOMALY_CODES.items()}

def generate_meter_readings(meter, features, labels, meter_index, interval_minutes, hot_days, rng):
    sample_count = len(features)
    power = generate_power(customer_type=meter.customer_type, capacity_kw=meter.capacity_kw, features=features, hot_days=hot_days, rng=rng)
    energy = power_to_energy(power, interval_minutes)
    energy[0] = 0
    spike_mask = labels == ANOMALY_CODES['SPIKE']
    energy[spike_mask] = meter.capacity_kw * rng.uniform(1.5, 3.0, size=int(spike_mask.sum())) * interval_minutes / 60.0
    reset_positions = np.flatnonzero(labels == ANOMALY_CODES['RESET'])
    initial_kwh = rng.uniform(100, 10000)
    totals = apply_meter_resets(energy, reset_positions, initial_kwh)
    event_ids = meter_index * sample_count + np.arange(sample_count) + 1
    event_times = pd.DatetimeIndex(features['event_time'])
    delays = rng.integers(1, 11, size=sample_count)
    late_mask = labels == ANOMALY_CODES['LATE']
    delays[late_mask] = rng.integers(120, 3601, size=int(late_mask.sum()))
    ingest_times = event_times + pd.to_timedelta(delays, unit='s')
    readings = pd.DataFrame({'event_id': event_ids, 'meter_id': meter.meter_id, 'event_time': event_times, 'ingest_time': ingest_times, 'kwh_total': totals.round(6)})
    anomaly_mask = labels != 0
    truth = pd.DataFrame({'event_id': event_ids[anomaly_mask], 'meter_id': meter.meter_id, 'start': event_times[anomaly_mask], 'end': event_times[anomaly_mask] + pd.Timedelta(minutes=interval_minutes), 'type': [CODE_TO_NAME[int(code)] for code in labels[anomaly_mask]]})
    missing_mask = labels == ANOMALY_CODES['MISSING']
    duplicate_mask = labels == ANOMALY_CODES['DUPLICATE']
    duplicates = readings.loc[duplicate_mask].copy()
    readings = readings.loc[~missing_mask]
    readings = pd.concat([readings, duplicates], ignore_index=True)
    return (readings, truth)
