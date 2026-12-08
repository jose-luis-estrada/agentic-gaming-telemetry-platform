"""Environment config: config/environments/<name>.yaml plus credential env vars (spec section 5)."""

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import yaml
from pydantic import BaseModel, ConfigDict, SecretStr, ValidationError, model_validator

if TYPE_CHECKING:
    from pyarrow import fs

CONFIG_DIR = Path(__file__).resolve().parents[3] / "config" / "environments"
CREDENTIAL_VARS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")


class ConfigError(ValueError):
    """Environment config is missing or invalid, or a required env var is unset."""


class StorageUnavailable(RuntimeError):
    """The object store cannot be reached, rejects the credentials, or lacks the bucket."""


class Environment(BaseModel):
    # hide_input_in_errors: a ValidationError must never carry the credential values.
    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    name: str
    lake_uri: str
    s3_endpoint: str
    bucket: str
    dbt_target: str
    spark_conf: dict[str, str] = {}
    access_key_id: SecretStr
    secret_access_key: SecretStr

    @model_validator(mode="after")
    def _consistent(self) -> "Environment":
        url = urlsplit(self.s3_endpoint)
        if url.username is not None or url.password is not None:
            raise ValueError("s3_endpoint must not contain user info (credentials come from env)")
        if url.scheme not in ("http", "https") or not url.hostname:
            raise ValueError(
                f"s3_endpoint {self.s3_endpoint!r} must be http:// or https://host:port"
            )
        if urlsplit(self.lake_uri).netloc != self.bucket:
            raise ValueError(f"lake_uri {self.lake_uri!r} is not in bucket {self.bucket!r}")
        return self


def load_environment(
    name: str, env: Mapping[str, str], config_dir: Path = CONFIG_DIR
) -> Environment:
    """Build the Environment for `name`; credentials come only from `env`.

    Pass `os.environ`: Spark's s3a provider reads the process environment, so another mapping
    would make check_storage and Spark use different credentials.
    """
    path = config_dir / f"{name}.yaml"
    try:
        raw = yaml.safe_load(path.read_text())
    except FileNotFoundError:
        raise ConfigError(f"no environment config {path}") from None
    except yaml.YAMLError as exc:
        # Report the position only: the YAML error quotes file content, which must not leak.
        mark = getattr(exc, "problem_mark", None)
        where = f" at line {mark.line + 1}, column {mark.column + 1}" if mark else ""
        raw, invalid = None, f"{path}: invalid YAML{where}"
    else:
        invalid = ""
    if invalid:
        raise ConfigError(invalid)  # outside `except`: no chained YAMLError
    for var in CREDENTIAL_VARS:
        if not env.get(var):
            raise ConfigError(f"environment variable {var} is not set")
    if not isinstance(raw, dict):
        raise ConfigError(f"{path}: expected a mapping")
    for key in ("name", "access_key_id", "secret_access_key"):
        if key in raw:
            raise ConfigError(f"{path}: {key} must not be set in the environment file")
    try:
        return Environment.model_validate(
            {
                **raw,
                "name": name,
                "access_key_id": env["AWS_ACCESS_KEY_ID"],
                "secret_access_key": env["AWS_SECRET_ACCESS_KEY"],
            }
        )
    except ValidationError as exc:
        # Keep only field locations and messages: the error object itself holds the input
        # (credentials), so it must not stay reachable as __cause__ or __context__.
        details = _describe(exc)
    raise ConfigError(f"{path}: {details}")


def _describe(exc: ValidationError) -> str:
    parts = []
    for err in exc.errors(include_input=False):
        loc = ".".join(str(p) for p in err["loc"])
        msg = err["msg"].removeprefix("Value error, ")
        parts.append(f"{loc}: {msg}" if loc else msg)
    return "; ".join(parts)


def s3_filesystem(envt: Environment, fail_fast: bool = False) -> "fs.S3FileSystem":
    """A pyarrow S3 filesystem for the lake; paths are "<bucket>/<key>"."""
    from pyarrow import fs

    url = urlsplit(envt.s3_endpoint)
    options: dict[str, object] = {}
    if fail_fast:
        options = {
            "connect_timeout": 2,
            "request_timeout": 5,
            "retry_strategy": fs.AwsStandardS3RetryStrategy(max_attempts=1),
        }
    return fs.S3FileSystem(
        endpoint_override=url.netloc,
        scheme=url.scheme,
        access_key=envt.access_key_id.get_secret_value(),
        secret_key=envt.secret_access_key.get_secret_value(),
        **options,
    )


def check_storage(envt: Environment) -> None:
    """Fail fast, naming endpoint and bucket, if the lake bucket is not usable."""
    from pyarrow import fs

    where = f"endpoint {envt.s3_endpoint}, bucket {envt.bucket!r}"
    try:
        info = s3_filesystem(envt, fail_fast=True).get_file_info(envt.bucket)
    except (OSError, ValueError) as exc:  # pyarrow raises ArrowInvalid (a ValueError) too
        raise StorageUnavailable(f"object store unusable ({where}): {exc}") from exc
    if info.type != fs.FileType.Directory:
        raise StorageUnavailable(f"bucket missing ({where})")
