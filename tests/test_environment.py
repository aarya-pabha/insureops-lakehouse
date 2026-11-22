"""Environment and dependency isolation smoke tests."""

import importlib
import importlib.metadata
import os
import sys
import tomllib
from decimal import Decimal
from pathlib import Path

import pytest


def test_python_version_is_3_12() -> None:
    """Verify the test runtime uses Python 3.12."""
    assert sys.version_info[:2] == (3, 12)


def test_pyspark_core_status_intact_without_databricks_connect() -> None:
    """Verify local PySpark is intact and databricks-connect is absent."""
    from pyspark.core.status import SparkExecutorInfo

    assert SparkExecutorInfo is not None
    with pytest.raises(importlib.metadata.PackageNotFoundError):
        importlib.metadata.distribution("databricks-connect")


def test_local_spark_decimal_calculation(spark_session) -> None:
    """Verify local Spark boots offline and evaluates Decimal DataFrame math."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType, StructField, StructType

    schema = StructType(
        [
            StructField("paid", DecimalType(12, 2), nullable=False),
            StructField("reserve", DecimalType(12, 2), nullable=False),
        ]
    )
    df = spark_session.createDataFrame(
        [
            (Decimal("15000.50"), Decimal("10000.25")),
            (Decimal("2500.00"), Decimal("500.25")),
        ],
        schema=schema,
    )
    total_row = df.select(
        F.sum(F.col("paid") + F.col("reserve")).cast(DecimalType(12, 2)).alias("total_incurred")
    ).collect()[0]

    assert spark_session.sparkContext.master == "local[1]"
    assert total_row["total_incurred"] == Decimal("28001.00")


def test_spark_session_enforces_worker_env_isolation(spark_session) -> None:
    """Verify spark_session strips external Spark env vars and pins driver/worker Python."""
    assert spark_session is not None
    assert spark_session.conf.get("spark.sql.shuffle.partitions") == "2"
    assert os.environ["PYSPARK_PYTHON"] == sys.executable
    assert os.environ["PYSPARK_DRIVER_PYTHON"] == sys.executable
    assert "SPARK_HOME" not in os.environ
    assert "SPARK_REMOTE" not in os.environ


def test_local_spark_udf_uses_python_3_12_worker(spark_session) -> None:
    """Verify a PySpark Python UDF executes offline with matching Python 3.12 worker."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType, IntegerType

    @F.udf(returnType=ArrayType(IntegerType()))
    def _worker_python_version(_):
        return [sys.version_info.major, sys.version_info.minor]

    df = spark_session.createDataFrame([(1,)], ["id"])
    row = df.select(_worker_python_version(F.col("id")).alias("worker_version")).collect()[0]

    assert tuple(row["worker_version"]) == (3, 12)


@pytest.mark.parametrize(
    "module_name",
    [
        "openai",
        "mlflow",
        "langgraph",
        "databricks.sdk",
        "fastapi",
        "uvicorn",
        "src",
    ],
)
def test_core_dependencies_importable(module_name: str) -> None:
    """Verify core runtime packages and src package import cleanly."""
    module = importlib.import_module(module_name)
    assert module is not None


def test_app_dependencies_in_core_and_no_requirements_txt() -> None:
    """Keep FastAPI/Uvicorn in core dependencies for uv Databricks Apps and avoid pip fallback."""
    repo_root = Path(__file__).resolve().parents[1]
    pyproject = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    core_deps = [dep.lower() for dep in pyproject["project"]["dependencies"]]
    dev_deps = [dep.lower() for dep in pyproject["project"]["optional-dependencies"]["dev"]]

    assert any(dep.startswith("fastapi") for dep in core_deps)
    assert any(dep.startswith("uvicorn") for dep in core_deps)
    assert not any(dep.startswith("pyspark") for dep in core_deps)
    assert any(dep.startswith("pyspark") for dep in dev_deps)
    assert not (repo_root / "requirements.txt").exists()
