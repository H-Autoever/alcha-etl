import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


@dataclass
class Settings:
    mongo_uri: str
    mongo_database: str
    mongo_collection: str
    mongo_query: Dict[str, Any]
    mongo_projection: Optional[Dict[str, int]]
    batch_size: int
    s3_bucket: str
    s3_prefix: str
    output_filename_template: str
    output_timestamp_format: str
    parquet_compression: str
    aws_region: Optional[str]
    lookback_seconds: Optional[int]
    s3_key_template: Optional[str]
    state_s3_bucket: Optional[str]
    state_s3_key: Optional[str]
    partition_field: str
    filename_sequence_width: int
    output_timezone: str

    def render_s3_key(
        self,
        *,
        reference_time: Optional[datetime] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> str:
        zone = ZoneInfo(self.output_timezone)
        base_time = reference_time or datetime.now(timezone.utc)
        if base_time.tzinfo is None:
            base_time = base_time.replace(tzinfo=timezone.utc)
        now = base_time.astimezone(zone)

        formatted_timestamp = now.strftime(self.output_timestamp_format)

        template_context: Dict[str, Any] = {
            "collection": self.mongo_collection,
            "timestamp": formatted_timestamp,
            "timestamp_obj": now,
        }
        if context:
            template_context.update(context)

        filename = self.output_filename_template.format(**template_context)

        prefix = self.s3_prefix.rstrip("/") if self.s3_prefix else ""
        if prefix:
            prefix = f"{prefix}/"

        key_context = dict(template_context)
        key_context.update(
            {
                "prefix": prefix,
                "filename": filename,
            }
        )

        if self.s3_key_template:
            key = self.s3_key_template.format(**key_context)
        else:
            key = f"{prefix}{filename}"

        return key.lstrip("/")


class SettingsError(RuntimeError):
    pass


def _load_json_env_var(name: str, default: Optional[str] = None) -> Dict[str, Any]:
    raw_value = os.getenv(name, default)
    if raw_value in (None, ""):
        return {}

    try:
        parsed = json.loads(raw_value)
    except json.JSONDecodeError as exc:
        raise SettingsError(f"Environment variable {name} must be valid JSON") from exc

    if not isinstance(parsed, dict):
        raise SettingsError(f"Environment variable {name} must decode to a JSON object")

    return parsed


def load_settings() -> Settings:
    try:
        mongo_uri = os.environ["MONGO_URI"]
        mongo_database = os.environ["MONGO_DATABASE"]
        mongo_collection = os.environ["MONGO_COLLECTION"]
        s3_bucket = os.environ["S3_BUCKET"]
    except KeyError as exc:
        raise SettingsError(f"Missing required environment variable: {exc.args[0]}") from exc

    settings = Settings(
        mongo_uri=mongo_uri,
        mongo_database=mongo_database,
        mongo_collection=mongo_collection,
        mongo_query=_load_json_env_var("MONGO_QUERY", default="{}"),
        mongo_projection=_load_projection(),
        batch_size=_load_int_env("MONGO_BATCH_SIZE", default=1000),
        s3_bucket=s3_bucket,
        s3_prefix=os.getenv("S3_PREFIX", ""),
        output_filename_template=os.getenv(
            "OUTPUT_FILENAME_TEMPLATE", "{collection}-{timestamp}.parquet"
        ),
        output_timestamp_format=os.getenv("OUTPUT_TIMESTAMP_FORMAT", "%Y%m%dT%H%M%SZ"),
        parquet_compression=os.getenv("PARQUET_COMPRESSION", "snappy"),
        aws_region=os.getenv("AWS_REGION"),
        lookback_seconds=_load_optional_int_env("LOOKBACK_SECONDS"),
        s3_key_template=os.getenv("S3_KEY_TEMPLATE"),
        state_s3_bucket=os.getenv("STATE_S3_BUCKET"),
        state_s3_key=os.getenv("STATE_S3_KEY"),
        partition_field=os.getenv("PARTITION_FIELD", "vehicle_id"),
        filename_sequence_width=_load_int_env("FILENAME_SEQUENCE_WIDTH", default=5),
        output_timezone=_load_timezone_env("OUTPUT_TIMEZONE", default="UTC"),
    )

    return settings


def _load_projection() -> Optional[Dict[str, int]]:
    raw = os.getenv("MONGO_PROJECTION")
    if not raw:
        return None

    parsed = _load_json_env_var("MONGO_PROJECTION")
    normalized: Dict[str, int] = {}
    for key, value in parsed.items():
        if value in (0, 1):
            normalized[key] = int(value)
        else:
            raise SettingsError("Projection values must be 0 or 1")
    return normalized


def _load_int_env(name: str, default: int) -> int:
    raw_value = os.getenv(name)
    if raw_value is None or raw_value == "":
        return default
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise SettingsError(f"Environment variable {name} must be an integer") from exc
    if value <= 0:
        raise SettingsError(f"Environment variable {name} must be positive")
    return value


def _load_optional_int_env(name: str) -> Optional[int]:
    raw_value = os.getenv(name)
    if raw_value is None or raw_value == "":
        return None
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise SettingsError(f"Environment variable {name} must be an integer") from exc
    if value <= 0:
        raise SettingsError(f"Environment variable {name} must be positive")
    return value


def _load_timezone_env(name: str, *, default: str) -> str:
    value = os.getenv(name, default)
    try:
        ZoneInfo(value)
    except ZoneInfoNotFoundError as exc:
        raise SettingsError(f"Invalid timezone '{value}' for {name}") from exc
    return value
