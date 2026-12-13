import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = "postgresql://traffic:traffic_local@127.0.0.1:56432/traffic_platform"
    kafka_servers: str = "127.0.0.1:29092"
    lane: str = "live"
    partitions: int = 12
    poll_seconds: float = 5
    finalize_delay_seconds: int = 90
    max_offsets_per_trigger: int = 20000
    spark_partitions: int = 4
    trigger_seconds: int = 20
    forecast_threads: int = 2
    checkpoint_dir: str = "/data/checkpoints/live"
    lake_dir: str = "/data/lake"
    api_token: str = ""
    lake_bucket_uri: str = ""
    image_index_bucket_uri: str = ""
    lake_batch_rows: int = 5000
    lake_max_batches: int = 8
    lake_hot_hours: int = 48
    lake_cache_hours: int = 24
    lake_retention_apply: int = 0
    lake_minute_dataset: str = "minute_features"

    @classmethod
    def env(cls):
        default = cls()
        values = {}
        for name, field in cls.__dataclass_fields__.items():
            value = os.getenv(name.upper(), getattr(default, name))
            values[name] = field.type(value)
        result = cls(**values)
        if result.lane not in ("live", "backfill"):
            raise ValueError("LANE must be live or backfill")
        if result.lake_minute_dataset not in ('minute_features', 'minute_series_v1'):
            raise ValueError('LAKE_MINUTE_DATASET must be minute_features or minute_series_v1')
        if min(result.partitions, result.spark_partitions, result.max_offsets_per_trigger,
               result.trigger_seconds, result.forecast_threads) < 1:
            raise ValueError("partition and batch limits must be positive")
        if result.finalize_delay_seconds < 0 or result.poll_seconds <= 0:
            raise ValueError("invalid timing configuration")
        return result

    def topic(self, kind):
        return f"traffic.{self.lane}.{kind}.v1"
