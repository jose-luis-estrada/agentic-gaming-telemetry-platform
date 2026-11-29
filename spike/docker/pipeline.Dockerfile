FROM ghcr.io/astral-sh/uv:0.13.10 AS uv
FROM eclipse-temurin:17-jre@sha256:541b08fc7f494edf14e436ff6bfb55767e4a115c87bfc547b8c5de957b58737f
COPY --from=uv /uv /uvx /usr/local/bin/
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_LINK_MODE=copy
RUN uv venv --python 3.12 /opt/venv
ENV VIRTUAL_ENV=/opt/venv PATH=/opt/venv/bin:$PATH
COPY requirements.txt /tmp/requirements.txt
RUN uv pip install -r /tmp/requirements.txt && uv pip freeze > /opt/pip-freeze.txt

ARG MVN=https://repo1.maven.org/maven2
ARG JARS=/opt/venv/lib/python3.12/site-packages/pyspark/jars
RUN set -eux; cd "$JARS"; \
    for c in \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4 \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262 \
      io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2 \
      io/delta/delta-storage/3.3.2/delta-storage-3.3.2 ; do \
      f=$(basename $c).jar; \
      curl -fsSL -o "$f" "$MVN/$c.jar"; \
      echo "$(curl -fsSL $MVN/$c.jar.sha1)  $f" | sha1sum -c -; \
      sha1sum "$f" >> /opt/jar-sha1.txt; \
    done
COPY docker/spark-defaults.conf /opt/venv/lib/python3.12/site-packages/pyspark/conf/spark-defaults.conf
WORKDIR /work
CMD ["sleep", "infinity"]
