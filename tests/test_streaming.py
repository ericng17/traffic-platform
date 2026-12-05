import os

import pytest

from traffic_platform.streaming import jdbc_options


def test_jdbc_preserves_escaped_credentials_and_tls():
    options = jdbc_options("postgresql://u%40x:p%3Aword@localhost:5433/traffic?sslmode=require")
    assert options["user"] == "u@x" and options["password"] == "p:word"
    assert options["sslmode"] == "require" and options["url"].endswith(":5433/traffic")


@pytest.mark.spark
@pytest.mark.skipif(os.getenv("RUN_SPARK_INTEGRATION") != "1", reason="Spark runs on VPS/CI, not laptop")
def test_real_spark_minute_aggregation():
    from pyspark.sql import SparkSession
    from traffic_platform.streaming import aggregate_frame
    spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        rows = [("c", "d", 120, "ok", 65., 2., 0., 1., 0., 3),
                ("c", "d", 120, "ok", 85., 4., 0., 3., 0., 3),
                ("c", "d", 120, "error", 95., None, None, None, None, 3)]
        columns = ["camera_id", "detector_id", "minute_end", "status", "captured_epoch",
                   "two_wheel", "bus", "car", "truck", "revision"]
        row = aggregate_frame(spark.createDataFrame(rows, columns)).first().asDict()
        assert row["valid_images"] == 2 and row["error_images"] == 1
        assert row["two_wheel"] == 3 and row["car"] == 2 and row["span_seconds"] == 20
        assert row["eligible"] is False
    finally:
        spark.stop()
