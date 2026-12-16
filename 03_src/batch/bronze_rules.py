"""Shared implementation used by V2."""

import argparse
import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import functions as F
SRC_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SRC_ROOT))
from common.config import get_data_path
from common.schemas import READING_SCHEMA
from common.spark_session import create_spark

def validate_schema(df):
    actual = {field.name: field.dataType for field in df.schema.fields}
    expected = {field.name: field.dataType for field in READING_SCHEMA.fields}
    if actual != expected:
        raise ValueError(f'Invalid schema.\nActual: {actual}\nExpected: {expected}')
    print('[PASS] Bronze source schema')
