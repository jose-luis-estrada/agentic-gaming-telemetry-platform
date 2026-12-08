"""Environment seam: config/environments/*.yaml + env vars (spec section 5)."""

import time
from pathlib import Path

import pytest

from telemetry.environment import (
    ConfigError,
    Environment,
    StorageUnavailable,
    check_storage,
    load_environment,
)

ROOT = Path(__file__).parents[2]
CREDS = {"AWS_ACCESS_KEY_ID": "dummy-access", "AWS_SECRET_ACCESS_KEY": "dummy-secret"}


def test_local_environment_loads() -> None:
    envt = load_environment("local", CREDS)
    assert envt.name == "local"
    assert envt.lake_uri == "s3a://lake"
    assert envt.s3_endpoint == "http://seaweedfs:8333"
    assert envt.bucket == "lake"
    assert envt.dbt_target == "local"
    assert envt.spark_conf == {}
    assert envt.access_key_id.get_secret_value() == "dummy-access"
    assert envt.secret_access_key.get_secret_value() == "dummy-secret"


def test_secrets_never_appear_in_repr() -> None:
    envt = load_environment("local", CREDS)
    assert "dummy-access" not in repr(envt) and "dummy-secret" not in repr(envt)


@pytest.mark.parametrize("missing", ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"])
def test_missing_env_var_names_the_variable(missing: str) -> None:
    env = {k: v for k, v in CREDS.items() if k != missing}
    with pytest.raises(ConfigError, match=f"environment variable {missing} is not set"):
        load_environment("local", env)


def test_empty_env_var_counts_as_missing() -> None:
    with pytest.raises(ConfigError, match="environment variable AWS_SECRET_ACCESS_KEY is not set"):
        load_environment("local", {**CREDS, "AWS_SECRET_ACCESS_KEY": ""})


def test_unknown_environment_names_the_file() -> None:
    with pytest.raises(ConfigError, match=r"no environment config .*prod\.yaml"):
        load_environment("prod", CREDS)


def test_invalid_environment_file_is_a_config_error(tmp_path: Path) -> None:
    (tmp_path / "bad.yaml").write_text("lake_uri: s3a://lake\nbucket: lake\n")
    with pytest.raises(ConfigError, match=r"bad\.yaml: s3_endpoint: Field required"):
        load_environment("bad", CREDS, config_dir=tmp_path)


def test_lake_uri_must_be_in_the_bucket(tmp_path: Path) -> None:
    (tmp_path / "x.yaml").write_text(
        "lake_uri: s3a://other\ns3_endpoint: http://h:1\nbucket: lake\ndbt_target: local\n"
    )
    with pytest.raises(ConfigError, match="lake_uri 's3a://other' is not in bucket 'lake'"):
        load_environment("x", CREDS, config_dir=tmp_path)


def test_local_config_agrees_with_the_image_spark_defaults() -> None:
    # PySpark stages and the dbt session read docker/spark-defaults.conf; local.yaml must match it.
    conf = dict(
        line.split(None, 1)
        for line in (ROOT / "docker" / "spark-defaults.conf").read_text().splitlines()
        if line.strip() and not line.startswith("#")
    )
    envt = load_environment("local", CREDS)
    assert conf["spark.hadoop.fs.s3a.endpoint"].strip() == envt.s3_endpoint
    assert conf["spark.sql.warehouse.dir"].strip().startswith(f"s3a://{envt.bucket}/")


def test_check_storage_fails_fast_naming_endpoint_and_bucket() -> None:
    envt = Environment(
        name="t",
        lake_uri="s3a://lake",
        s3_endpoint="http://127.0.0.1:9",  # discard port: nothing listens
        bucket="lake",
        dbt_target="local",
        access_key_id="a",
        secret_access_key="b",
    )
    start = time.monotonic()
    with pytest.raises(StorageUnavailable) as exc:
        check_storage(envt)
    assert time.monotonic() - start < 15
    assert "http://127.0.0.1:9" in str(exc.value) and "'lake'" in str(exc.value)
