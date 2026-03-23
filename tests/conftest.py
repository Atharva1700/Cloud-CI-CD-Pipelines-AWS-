import os
import sys
import pytest

def pytest_configure(config):
    """Set environment variables for all tests."""
    # Fix PySpark on Windows — must be set before SparkSession creates
    os.environ["PYSPARK_PYTHON"]        = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Lambda and Glue env vars
    os.environ["GLUE_JOB_NAME"]        = "ride-etl-job"
    os.environ["PROCESSED_BUCKET"]     = "ride-processed-data"
    os.environ["LOCALSTACK_ENDPOINT"]  = "http://localhost:4566"