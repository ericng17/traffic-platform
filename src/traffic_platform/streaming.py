"""Spark executes aggregation; PostgreSQL makes retries and late corrections idempotent.

No event-time watermark discards historical data. Live and backfill use separate lanes.
Only touched minute buckets are read back through JDBC, bounded to 4096 buckets per pass.
"""

import json
from urllib.parse import parse_qs, unquote, urlsplit

from .store import Store


def jdbc_options(database_url):
    url = urlsplit(database_url)
    host = url.hostname
    if ":" in host:
        host = "[" + host + "]"
    result = {
        "url": f"jdbc:postgresql://{host}:{url.port or 5432}{url.path}",
        "user": unquote(url.username or ""), "password": unquote(url.password or ""),
        "driver": "org.postgresql.Driver", "fetchsize": "5000",
    }
    if "sslmode" in parse_qs(url.query):
        result["sslmode"] = parse_qs(url.query)["sslmode"][0]
    return result


def aggregate_frame(frame):
    from pyspark.sql import functions as f
    keys = ["camera_id", "detector_id", "minute_end"]
    valid = f.col("status") == "ok"
    result = frame.groupBy(*keys).agg(
        f.max("revision").alias("revision"),
        f.sum(f.when(valid, 1).otherwise(0)).alias("valid_images"),
        f.sum(f.when(~valid, 1).otherwise(0)).alias("error_images"),
        (f.max(f.when(valid, f.col("captured_epoch")))
         - f.min(f.when(valid, f.col("captured_epoch")))).alias("span_seconds"),
        *[f.avg(f.when(valid, f.col(name))).alias(name) for name in ("two_wheel", "bus", "car", "truck")],
    ).fillna({"span_seconds": 0.0})
    return result.withColumn("eligible", (f.col("valid_images") >= 2)
                             & (f.col("span_seconds") >= 10) & (f.col("error_images") == 0))


def ingest_partition(rows, database_url, lane):
    store = Store(database_url)
    # A partition owns one connection, not one connection per observation.
    with store.connect() as conn:
        for row in rows:
            raw = row["value"]
            try:
                payload = json.loads(raw)
            except (ValueError, TypeError) as error:
                store.dead_letter(conn, lane, "counts-json", {"raw": str(raw)[:4096]}, error)
                continue
            from .contracts import CountEvent
            try:
                event = CountEvent.model_validate(payload)
            except (ValueError, TypeError) as error:
                store.dead_letter(conn, lane, "counts", payload, error)
                continue
            store.insert_count(conn, lane, event)


def drain_dirty(spark, store, settings):
    options = jdbc_options(settings.database_url)
    while True:
        with store.connect() as conn:
            pending = conn.execute("SELECT 1 FROM dirty_minutes WHERE lane=%s LIMIT 1",
                                   (settings.lane,)).fetchone()
        if not pending:
            return
        source = spark.read.format("jdbc").options(**options).option(
            "dbtable", store.dirty_query(settings.lane)
        ).load()
        result = aggregate_frame(source)
        store.save_minutes(settings.lane, (row.asDict() for row in result.toLocalIterator()))


def run_stream(store, settings, available_now=False):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("traffic-" + settings.lane)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(settings.spark_partitions))
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", settings.kafka_servers)
              .option("subscribe", settings.topic("counts"))
              .option("startingOffsets", "earliest")
              .option("failOnDataLoss", "true")
              .option("maxOffsetsPerTrigger", settings.max_offsets_per_trigger)
              .load().selectExpr("CAST(value AS STRING) AS value"))
    database_url, lane = settings.database_url, settings.lane

    def process(batch, batch_id):
        batch.foreachPartition(lambda rows: ingest_partition(rows, database_url, lane))
        drain_dirty(spark, store, settings)
        print(json.dumps({"stage": "spark", "batch_id": batch_id, "lane": lane}), flush=True)

    # Finish previously committed inbox rows before asking Kafka for new data.
    drain_dirty(spark, store, settings)
    query = source.writeStream.foreachBatch(process).option("checkpointLocation", settings.checkpoint_dir)
    query = (query.trigger(availableNow=True) if available_now
             else query.trigger(processingTime=f"{settings.trigger_seconds} seconds"))
    try:
        query.start().awaitTermination()
    finally:
        spark.stop()
