"""Shared implementation used by V2."""

import argparse
import json
import math
import sys
import time
from pathlib import Path
from pyspark.sql import functions as F
from pyspark import StorageLevel
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.config import get_data_path
from common.schemas import TARIFF_SCHEMA
from common.spark_session import create_spark
from batch.tariff_rules import calculate_cost

def aggregate_cost(df, keys):
    return df.groupBy(*keys).agg(F.count('*').alias('costed_intervals'), F.sum('consumption_kwh').alias('costed_kwh'), F.sum('estimated_cost_vnd').alias('estimated_cost_vnd'))
