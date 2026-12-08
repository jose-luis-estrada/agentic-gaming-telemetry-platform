"""SparkSession construction: the only place stages get a session from."""

from pyspark.sql import SparkSession

from telemetry.environment.config import Environment


def build_spark(envt: Environment, app_name: str) -> SparkSession:
    """A Hive-enabled session: the image's spark-defaults.conf plus the environment's overrides.

    Call once per process: getOrCreate returns an existing session and ignores new overrides.
    """
    builder = SparkSession.builder.appName(app_name).enableHiveSupport()
    for key, value in envt.spark_conf.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
