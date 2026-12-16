FROM ghcr.io/astral-sh/uv:0.12.21 AS uv
FROM python:3.12-slim-bookworm AS core
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 HF_HOME=/data/cache/hf
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY src ./src
RUN uv sync --frozen --no-dev
COPY scripts ./scripts
COPY config ./config
RUN mkdir -p /data /artifacts
ENTRYPOINT ["traffic-platform"]

FROM core AS yolo
RUN apt-get update && apt-get install -y --no-install-recommends libgl1 libglib2.0-0 libgomp1 \
    && rm -rf /var/lib/apt/lists/*
RUN uv sync --frozen --no-dev --extra gpu

FROM core AS forecast
RUN uv sync --frozen --no-dev --extra forecast

FROM core AS spark
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1
RUN uv sync --frozen --no-dev --extra spark
# Resolve JVM connectors at build time, not on the first production micro-batch.
RUN spark-submit --master 'local[1]' --driver-memory 512m \
    --conf spark.jars.ivy=/opt/ivy \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.postgresql:postgresql:42.7.5 \
    /app/scripts/warm_spark.py
ENTRYPOINT ["/app/scripts/stream.sh"]
