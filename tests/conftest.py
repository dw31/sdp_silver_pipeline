"""Shared pytest fixtures for the SDP Silver pipeline test suite."""

import os
import sys

# Patch numpy compatibility for PySpark 3.5.x with numpy 2.0+
import numpy as np
if not hasattr(np, "NaN"):
    np.NaN = np.nan

import pytest
from pyspark.sql import SparkSession

# Add project root to path so lib/ is importable
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


@pytest.fixture(scope="session")
def spark():
    """Create a shared SparkSession for all tests in the session."""
    session = (
        SparkSession.builder
        .master("local[*]")
        .appName("sdp_silver_pipeline_tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse-tests")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
