#!/bin/sh
set -eu
exec /app/.venv/bin/spark-submit \
  --master "${SPARK_MASTER:-local[2]}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" \
  --conf spark.jars.ivy=/opt/ivy \
  --conf spark.ui.enabled=false \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.postgresql:postgresql:42.7.5 \
  /app/scripts/spark_job.py stream "$@"
