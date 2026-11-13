"""Pytest test configuration and fixtures."""

import os
import sys

import pytest


@pytest.fixture(scope="session")
def spark_session(tmp_path_factory):
    """Provide a strict offline local SparkSession for PySpark transformation tests."""
    os.environ.pop("SPARK_REMOTE", None)
    os.environ.pop("SPARK_HOME", None)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    warehouse_dir = tmp_path_factory.mktemp("spark_warehouse").as_uri()

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("InsureOpsTests")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        yield spark
    finally:
        spark.stop()
