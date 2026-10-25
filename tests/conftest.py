"""Pytest test configuration and fixtures."""

import pytest
# Note: For local unit testing, SparkSession can be instantiated locally
# or connected to serverless Databricks compute via Databricks Connect.


@pytest.fixture(scope="session")
def spark_session():
    """Provides a local or remote SparkSession fixture for PySpark transformation tests."""
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.master("local[1]").appName("InsureOpsTests").getOrCreate()
        yield spark
        spark.stop()
    except Exception:
        pytest.skip("Local PySpark not installed or cluster not connected")
