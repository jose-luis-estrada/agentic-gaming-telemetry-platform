# Pipeline image: JRE 17 + Python 3.12 (uv) + the locked project dependencies + Spark jars.
# Versions and checksums: docs/adr/0002-stack-versions.md and docs/adr/0003-pipeline-image.md.
FROM ghcr.io/astral-sh/uv:0.13.10@sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f AS uv

FROM eclipse-temurin:17-jre@sha256:541b08fc7f494edf14e436ff6bfb55767e4a115c87bfc547b8c5de957b58737f
COPY --from=uv /uv /uvx /usr/local/bin/

ENV UV_PYTHON=3.12.16 \
    UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /work
COPY pyproject.toml uv.lock .python-version ./
# One locked set for local and image (Lead decision D5); the project itself is bind-mounted.
RUN uv sync --frozen --no-install-project

# Jars that pyspark does not bundle. SHA-1 values are fixed here, not fetched (ADR-0003).
ARG MVN=https://repo1.maven.org/maven2
RUN set -eux; \
    cd /opt/venv/lib/python3.12/site-packages/pyspark/jars; \
    fetch() { curl -fsSL -o "$2" "$MVN/$1/$2"; echo "$3  $2" | sha1sum -c -; }; \
    fetch org/apache/hadoop/hadoop-aws/3.3.4 hadoop-aws-3.3.4.jar \
        a65839fbf1869f81a1632e09f415e586922e4f80; \
    fetch com/amazonaws/aws-java-sdk-bundle/1.12.262 aws-java-sdk-bundle-1.12.262.jar \
        02deec3a0ad83d13d032b1812421b23d7a961eea; \
    fetch io/delta/delta-spark_2.12/3.3.2 delta-spark_2.12-3.3.2.jar \
        07fff11b74e7284eec27fe106f31c95b3acc8018; \
    fetch io/delta/delta-storage/3.3.2 delta-storage-3.3.2.jar \
        e24b01486ee7a26df8a2735eb186f4ee1821fc9e

COPY docker/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
# No dbt anonymous usage tracking: nothing is sent to outside services at runtime.
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    SPARK_CONF_DIR=/opt/spark/conf \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/work/src

CMD ["sleep", "infinity"]
