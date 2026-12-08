"""Environment seam against the live Compose stack (Review Focus 5)."""

import os
import subprocess
import sys

import pytest

from telemetry.environment import StorageUnavailable, check_storage, load_environment


def test_check_storage_passes_on_the_local_stack() -> None:
    check_storage(load_environment("local", os.environ))


def test_check_storage_reports_a_missing_bucket() -> None:
    envt = load_environment("local", os.environ).model_copy(
        update={"bucket": "no-such-bucket", "lake_uri": "s3a://no-such-bucket"}
    )
    with pytest.raises(StorageUnavailable, match=r"bucket missing .*'no-such-bucket'"):
        check_storage(envt)


def test_check_storage_reports_wrong_credentials() -> None:
    env = {**os.environ, "AWS_SECRET_ACCESS_KEY": "wrong-secret"}
    with pytest.raises(StorageUnavailable, match=r"http://seaweedfs:8333.*'lake'") as exc:
        check_storage(load_environment("local", env))
    assert "ACCESS_DENIED" in str(exc.value)


BUILD_SCRIPT = """
import os
from telemetry.environment import build_spark, load_environment
envt = load_environment("local", os.environ).model_copy(
    update={"spark_conf": {"spark.sql.shuffle.partitions": "7"}}
)
spark = build_spark(envt, "build-spark-test")
print("CONF", spark.conf.get("spark.sql.shuffle.partitions"),
      spark.conf.get("spark.sql.catalogImplementation"),
      spark.conf.get("spark.hadoop.fs.s3a.endpoint"))
spark.stop()
"""


def test_build_spark_applies_overrides_on_the_image_defaults() -> None:
    # Own process: Hive support uses the single-process Derby metastore.
    proc = subprocess.run(
        [sys.executable, "-c", BUILD_SCRIPT], capture_output=True, text=True, check=False
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    assert "CONF 7 hive http://seaweedfs:8333" in proc.stdout
