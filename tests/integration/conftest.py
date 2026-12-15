"""Integration fixtures. These tests run inside the pipeline container (make test-integration)."""

import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

LAKE = "s3a://lake"
HERE = Path(__file__).parent


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark every test in this directory as integration, so `make test` deselects them all."""
    for item in items:
        if item.path.is_relative_to(HERE):
            item.add_marker(pytest.mark.integration)


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    # No Hive support here: the embedded Derby metastore is single-process, and the Hive and
    # dbt tests use it from their own subprocesses. Config comes from SPARK_CONF_DIR.
    # A 1 GiB heap: this JVM lives for the whole run (stop() keeps it), next to each dbt
    # subprocess's own JVM, in one 6 GiB container (PR #15: two default heaps were OOM-killed).
    session = (
        SparkSession.builder.appName("integration-tests")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    # The setting only applies if this call started the JVM; fail loudly if it got the 3g default.
    jvm = session.sparkContext._jvm
    assert jvm is not None
    max_heap = jvm.java.lang.Runtime.getRuntime().maxMemory()
    assert max_heap <= 1.05 * 2**30, f"integration Spark heap {max_heap / 2**30:.2f} GiB, not 1 GiB"
    yield session
    session.stop()


@pytest.fixture
def run_prefix() -> str:
    """A fresh lake prefix per test, so reruns never see earlier data."""
    return f"{LAKE}/_it/{uuid.uuid4().hex}"
