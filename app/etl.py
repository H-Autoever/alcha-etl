import json
import logging
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from boto3.exceptions import Boto3Error
from botocore.client import BaseClient
from botocore.exceptions import ClientError
from bson import ObjectId
from bson.decimal128 import Decimal128
from pymongo import MongoClient
from pymongo.collection import Collection

from .config import Settings, SettingsError, load_settings

logger = logging.getLogger("mongo_s3_parquet_etl")


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )


def run_etl(settings: Settings) -> None:
    execution_time = datetime.now(timezone.utc)

    s3_client = boto3.client("s3", region_name=settings.aws_region)

    state_timestamp = load_state_watermark(s3_client, settings)

    effective_query = build_effective_query(
        base_query=settings.mongo_query,
        lookback_seconds=settings.lookback_seconds,
        last_successful_timestamp=state_timestamp,
        current_time=execution_time,
    )

    logger.info(
        "Starting ETL for collection '%s' in database '%s' with query %s",
        settings.mongo_collection,
        settings.mongo_database,
        effective_query,
    )

    with MongoClient(settings.mongo_uri) as client:
        collection = client[settings.mongo_database][settings.mongo_collection]

        batches = stream_batches(
            collection=collection,
            query=effective_query,
            projection=settings.mongo_projection,
            batch_size=settings.batch_size,
        )

        parquet_bytes, record_count, max_timestamp = convert_to_parquet(
            batches,
            compression=settings.parquet_compression,
        )

    if record_count == 0:
        logger.warning("No documents matched the query; skipping S3 upload")
        return

    object_key = settings.render_s3_key(reference_time=execution_time)
    logger.info("Uploading %s documents to s3://%s/%s", record_count, settings.s3_bucket, object_key)

    s3_client.put_object(Bucket=settings.s3_bucket, Key=object_key, Body=parquet_bytes)
    logger.info("Upload complete")

    if max_timestamp is not None:
        persist_state_watermark(
            s3_client=s3_client,
            settings=settings,
            watermark=max_timestamp,
        )


def stream_batches(
    collection: Collection,
    query: Dict[str, Any],
    projection: Dict[str, int] | None,
    batch_size: int,
) -> Iterator[List[Dict[str, Any]]]:
    cursor = collection.find(query, projection, batch_size=batch_size, no_cursor_timeout=True)

    try:
        batch: List[Dict[str, Any]] = []
        for document in cursor:
            batch.append(document)
            if len(batch) >= batch_size:
                logger.debug("Yielding batch of %s documents", len(batch))
                yield batch
                batch = []
        if batch:
            logger.debug("Yielding final batch of %s documents", len(batch))
            yield batch
    finally:
        cursor.close()


def convert_to_parquet(
    batches: Iterable[List[Dict[str, Any]]],
    *,
    compression: str,
) -> Tuple[bytes, int, Optional[datetime]]:
    sink = pa.BufferOutputStream()
    parquet_writer: pq.ParquetWriter | None = None
    total_records = 0
    max_timestamp: Optional[datetime] = None

    try:
        for batch in batches:
            normalized = _normalize_batch(batch)
            if not normalized:
                continue

            batch_max_ts = _max_timestamp(normalized)
            if batch_max_ts is not None and (max_timestamp is None or batch_max_ts > max_timestamp):
                max_timestamp = batch_max_ts

            frame = pd.json_normalize(normalized, sep=".")
            if frame.empty:
                continue

            table = pa.Table.from_pandas(frame, preserve_index=False)

            if parquet_writer is None:
                parquet_writer = pq.ParquetWriter(
                    sink,
                    table.schema,
                    compression=compression,
                    use_deprecated_int96_timestamps=False,
                )

            parquet_writer.write_table(table)
            total_records += len(frame)

    finally:
        if parquet_writer is not None:
            parquet_writer.close()

    if total_records == 0:
        return b"", 0, None

    parquet_buffer = sink.getvalue().to_pybytes()
    return parquet_buffer, total_records, max_timestamp


def _normalize_batch(batch: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    normalized: List[Dict[str, Any]] = []
    for document in batch:
        normalized.append(_sanitize(document))
    return normalized


def _sanitize(value: Any) -> Any:
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, Decimal128):
        return float(value.to_decimal())
    if isinstance(value, dict):
        return {key: _sanitize(inner) for key, inner in value.items()}
    if isinstance(value, list):
        return [_sanitize(item) for item in value]
    return value


def _max_timestamp(documents: List[Dict[str, Any]]) -> Optional[datetime]:
    latest: Optional[datetime] = None
    for document in documents:
        ts_value = document.get("timestamp")
        if isinstance(ts_value, datetime):
            candidate = ts_value
        elif isinstance(ts_value, str):
            try:
                candidate = datetime.fromisoformat(ts_value.replace("Z", "+00:00"))
            except ValueError:
                continue
        else:
            continue

        if candidate.tzinfo is None:
            candidate = candidate.replace(tzinfo=timezone.utc)

        if latest is None or candidate > latest:
            latest = candidate
    return latest


def main() -> None:
    configure_logging()
    try:
        settings = load_settings()
    except SettingsError as exc:
        logger.error("%s", exc)
        raise SystemExit(1) from exc

    run_etl(settings)


def build_effective_query(
    *,
    base_query: Dict[str, Any],
    lookback_seconds: Optional[int],
    last_successful_timestamp: Optional[datetime],
    current_time: datetime,
) -> Dict[str, Any]:
    query = deepcopy(base_query)

    clauses: List[Dict[str, Any]] = []

    if query:
        clauses.append(query)

    if lookback_seconds is not None:
        threshold = current_time - timedelta(seconds=lookback_seconds)
        clauses.append({"timestamp": {"$gte": threshold}})

    if last_successful_timestamp is not None:
        clauses.append({"timestamp": {"$gt": last_successful_timestamp}})

    if not clauses:
        return {}

    if len(clauses) == 1:
        return clauses[0]

    return {"$and": clauses}


def load_state_watermark(s3_client: BaseClient, settings: Settings) -> Optional[datetime]:
    state_key = settings.state_s3_key
    if not state_key:
        return None

    bucket = settings.state_s3_bucket or settings.s3_bucket
    try:
        response = s3_client.get_object(Bucket=bucket, Key=state_key)
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code")
        if error_code in {"NoSuchKey", "404"}:
            logger.info("No existing watermark state found at s3://%s/%s", bucket, state_key)
            return None
        logger.error("Failed to fetch watermark state: %s", exc)
        raise

    try:
        payload = json.loads(response["Body"].read().decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        logger.error("Invalid watermark state format: %s", exc)
        return None

    timestamp_str = payload.get("last_successful_timestamp")
    if not isinstance(timestamp_str, str):
        return None

    try:
        parsed = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))
    except ValueError:
        logger.warning("Unable to parse watermark timestamp '%s'", timestamp_str)
        return None

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    logger.info("Loaded watermark %s from s3://%s/%s", parsed.isoformat(), bucket, state_key)
    return parsed


def persist_state_watermark(*, s3_client: BaseClient, settings: Settings, watermark: datetime) -> None:
    state_key = settings.state_s3_key
    if not state_key:
        return

    bucket = settings.state_s3_bucket or settings.s3_bucket
    if watermark.tzinfo is None:
        watermark = watermark.replace(tzinfo=timezone.utc)

    payload = {
        "last_successful_timestamp": watermark.isoformat(),
        "collection": settings.mongo_collection,
    }

    try:
        s3_client.put_object(
            Bucket=bucket,
            Key=state_key,
            Body=json.dumps(payload).encode("utf-8"),
            ContentType="application/json",
        )
        logger.info("Updated watermark to %s at s3://%s/%s", watermark.isoformat(), bucket, state_key)
    except (ClientError, Boto3Error) as exc:
        logger.error("Failed to persist watermark state: %s", exc)


if __name__ == "__main__":
    main()
