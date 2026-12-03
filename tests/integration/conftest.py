"""Integration fixtures. These tests run inside the pipeline container (make test-integration)."""

import uuid
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

LAKE = "s3a://lake"


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    # No Hive support here: the embedded Derby metastore is single-process, and the Hive and
    # dbt tests use it from their own subprocesses. Config comes from SPARK_CONF_DIR.
    session = SparkSession.builder.appName("integration-tests").getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def run_prefix() -> str:
    """A fresh lake prefix per test, so reruns never see earlier data."""
    return f"{LAKE}/_it/{uuid.uuid4().hex}"
