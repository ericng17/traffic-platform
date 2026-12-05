import hashlib
import json
import math
from datetime import datetime, timezone
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

CLASSES = ["2-wheel vehicles", "bus", "car", "truck"]


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must include timezone")
    return value.astimezone(timezone.utc)


def minute_end(value):
    return (int(utc(value).timestamp()) // 60 + 1) * 60


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: Literal[1] = 1


class ImageEvent(Event):
    image_id: str = Field(min_length=1, max_length=256)
    camera_id: str = Field(min_length=1, max_length=256)
    captured_at: datetime
    image_uri: str
    image_sha256: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    row_index: int | None = Field(default=None, ge=0)
    image_column: str | None = None

    @field_validator("captured_at")
    @classmethod
    def timestamp(cls, value):
        return utc(value)

    @field_validator("image_uri")
    @classmethod
    def uri(cls, value):
        parsed = urlsplit(value)
        if parsed.scheme not in ("hf", "file", "") or parsed.query or parsed.fragment:
            raise ValueError("only durable hf:// or local file paths are accepted")
        if parsed.username or parsed.password or ".." in parsed.path.split("/"):
            raise ValueError("unsafe source URI")
        if value.startswith("hf://datasets/"):
            head = value[len("hf://datasets/"):].split("/", 2)
            if len(head) != 3 or "@" not in head[1]:
                raise ValueError("dataset URI must pin a commit: hf://datasets/owner/repo@sha/path")
            revision = head[1].split("@", 1)[1]
            if len(revision) != 40 or any(c not in "0123456789abcdef" for c in revision):
                raise ValueError("dataset revision must be a full commit SHA")
        elif parsed.scheme == "hf" and not value.startswith("hf://buckets/"):
            raise ValueError("unsupported HF source")
        return value

    @model_validator(mode="after")
    def locator(self):
        if (self.row_index is None) != (self.image_column is None):
            raise ValueError("embedded Parquet images require row_index and image_column")
        if self.image_uri.startswith("hf://buckets/") and not self.image_sha256:
            raise ValueError("mutable bucket sources require an expected image SHA256")
        return self


class CountEvent(Event):
    event_id: str = Field(pattern=r"^[a-f0-9]{64}$")
    image_id: str = Field(min_length=1, max_length=256)
    camera_id: str = Field(min_length=1, max_length=256)
    captured_at: datetime
    detector_id: str = Field(min_length=1, max_length=256)
    status: Literal["ok", "error"]
    counts: tuple[float, float, float, float] | None
    error: str | None = Field(default=None, max_length=500)
    max_det_reached: bool = False

    @field_validator("captured_at")
    @classmethod
    def timestamp(cls, value):
        return utc(value)

    @model_validator(mode="after")
    def consistent(self):
        if self.status == "ok":
            if self.counts is None or not all(math.isfinite(x) and x >= 0 for x in self.counts):
                raise ValueError("successful counts must be finite and nonnegative")
            if self.error is not None:
                raise ValueError("successful observation cannot contain an error")
        elif self.counts is not None or not self.error:
            raise ValueError("failed observations require null counts and an error")
        expected = digest([self.image_id, self.detector_id])
        if self.event_id != expected:
            raise ValueError("count event_id must identify image and detector configuration")
        return self


def from_legacy(row):
    """Read the existing traffic-pipeline manifest without changing source identity."""
    if "image_id" in row:
        return ImageEvent.model_validate(row)
    embedded = row.get("image_column") is not None and row.get("image_uri") is None
    return ImageEvent(
        image_id=row["source_image_id"], camera_id=str(row["camera_id"]),
        captured_at=row["observed_at"], image_uri=row.get("image_uri") or row["shard_uri"],
        image_sha256=row.get("image_sha256") or row.get("source_checksum"),
        row_index=int(row["row_index"]) if embedded else None,
        image_column=row.get("image_column") if embedded else None,
    )
