"""Shared pytest fixtures including a session-scoped local SparkSession."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.config import PipelineConfig
from src.pipeline.spark_session import create_spark_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Provide a lightweight local SparkSession shared across the test suite."""
    cfg = PipelineConfig(
        storage_backend="local",
        local_data_dir=tmp_path_factory.mktemp("session_data"),
        spark_master="local[2]",
        spark_app_name="medallion-lakehouse-tests",
    )
    session = create_spark_session(cfg)
    yield session
    session.stop()


@pytest.fixture()
def pipeline_config(tmp_path: Path) -> PipelineConfig:
    """Create an isolated temporary PipelineConfig per test function."""
    return PipelineConfig(
        storage_backend="local",
        local_data_dir=tmp_path / "data",
        table_format="parquet",
        spark_master="local[2]",
        spark_app_name="medallion-lakehouse-tests",
    )
