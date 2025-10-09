import json
import logging
from collections import defaultdict
from dataclasses import dataclass
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any, DefaultDict, Dict, Iterable, Iterator, List, Optional, Tuple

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


@dataclass
class ParquetArtifact:
    vehicle_id: str
    payload: bytes
    record_count: int


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )


def run_etl(settings: Settings) -> None:
    execution_time = datetime.now(timezone.utc)

    s3_client = boto3.client("s3", region_name=settings.aws_region)

    state_timestamp, sequence_state = load_state_watermark(s3_client, settings)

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

        artifacts, max_timestamp = convert_to_partitioned_parquet(
            batches,
            compression=settings.parquet_compression,
            partition_field=settings.partition_field,
        )

    if not artifacts:
        logger.warning("No documents matched the query; skipping S3 upload")
        return

    logger.info("Preparing upload for %s partition(s)", len(artifacts))

    sequences = dict(sequence_state)

    for artifact in sorted(artifacts, key=lambda a: a.vehicle_id):
        current_sequence = sequences.get(artifact.vehicle_id, 0)
        sequence = str(current_sequence).zfill(settings.filename_sequence_width)
        sequences[artifact.vehicle_id] = current_sequence + 1

        key = settings.render_s3_key(
            reference_time=execution_time,
            context={
                "vehicle_id": artifact.vehicle_id,
                "sequence": sequence,
            },
        )

        logger.info(
            "Uploading %s records for %s to s3://%s/%s",
            artifact.record_count,
            artifact.vehicle_id,
            settings.s3_bucket,
            key,
        )

        s3_client.put_object(Bucket=settings.s3_bucket, Key=key, Body=artifact.payload)

    logger.info("Upload complete")

    if max_timestamp is not None:
        persist_state_watermark(
            s3_client=s3_client,
            settings=settings,
            watermark=max_timestamp,
            sequences=sequences,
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


def convert_to_partitioned_parquet(
    batches: Iterable[List[Dict[str, Any]]],
    *,
    compression: str,
    partition_field: str,
) -> Tuple[List[ParquetArtifact], Optional[datetime]]:
    sinks: Dict[str, pa.BufferOutputStream] = {}
    writers: Dict[str, pq.ParquetWriter] = {}
    record_counts: DefaultDict[str, int] = defaultdict(int)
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

            if partition_field not in frame.columns:
                raise SettingsError(
                    f"Partition field '{partition_field}' not found in dataset columns: {list(frame.columns)}"
                )

            for partition_value, vehicle_frame in frame.groupby(partition_field):
                if pd.isna(partition_value):
                    logger.warning("Skipping records with missing %s", partition_field)
                    continue

                sanitized_value = _sanitize_partition_value(partition_value)
                table = pa.Table.from_pandas(vehicle_frame, preserve_index=False)

                writer = writers.get(sanitized_value)
                if writer is None:
                    sink = pa.BufferOutputStream()
                    writer = pq.ParquetWriter(
                        sink,
                        table.schema,
                        compression=compression,
                        use_deprecated_int96_timestamps=False,
                    )
                    sinks[sanitized_value] = sink
                    writers[sanitized_value] = writer

                writer.write_table(table)
                record_counts[sanitized_value] += len(table)

    finally:
        for writer in writers.values():
            writer.close()

    artifacts: List[ParquetArtifact] = []
    for vehicle_id, sink in sinks.items():
        payload = sink.getvalue().to_pybytes()
        artifacts.append(
            ParquetArtifact(
                vehicle_id=vehicle_id,
                payload=payload,
                record_count=record_counts[vehicle_id],
            )
        )

    return artifacts, max_timestamp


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


def _sanitize_partition_value(value: Any) -> str:
    text = str(value)
    sanitized = text.replace("/", "_")
    return sanitized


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


def load_state_watermark(
    s3_client: BaseClient, settings: Settings
) -> tuple[Optional[datetime], Dict[str, int]]:
    state_key = settings.state_s3_key
    if not state_key:
        return None, {}

    bucket = settings.state_s3_bucket or settings.s3_bucket
    try:
        response = s3_client.get_object(Bucket=bucket, Key=state_key)
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code")
        if error_code in {"NoSuchKey", "404"}:
            logger.info("No existing watermark state found at s3://%s/%s", bucket, state_key)
            return None, {}
        logger.error("Failed to fetch watermark state: %s", exc)
        raise

    try:
        payload = json.loads(response["Body"].read().decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        logger.error("Invalid watermark state format: %s", exc)
        return None, {}

    timestamp_str = payload.get("last_successful_timestamp")
    parsed_timestamp: Optional[datetime] = None
    if isinstance(timestamp_str, str):
        try:
            parsed_timestamp = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))
            if parsed_timestamp.tzinfo is None:
                parsed_timestamp = parsed_timestamp.replace(tzinfo=timezone.utc)
        except ValueError:
            logger.warning("Unable to parse watermark timestamp '%s'", timestamp_str)

    sequence_raw = payload.get("sequence", {})
    sequence_map: Dict[str, int] = {}
    if isinstance(sequence_raw, dict):
        for key, value in sequence_raw.items():
            try:
                sequence_map[str(key)] = int(value)
            except (TypeError, ValueError):
                continue

    if parsed_timestamp is not None:
        logger.info(
            "Loaded watermark %s from s3://%s/%s", parsed_timestamp.isoformat(), bucket, state_key
        )

    return parsed_timestamp, sequence_map


def persist_state_watermark(
    *,
    s3_client: BaseClient,
    settings: Settings,
    watermark: datetime,
    sequences: Dict[str, int],
) -> None:
    state_key = settings.state_s3_key
    if not state_key:
        return

    bucket = settings.state_s3_bucket or settings.s3_bucket
    if watermark.tzinfo is None:
        watermark = watermark.replace(tzinfo=timezone.utc)

    sequence_payload = {str(key): int(value) for key, value in sequences.items()}
    payload = {
        "last_successful_timestamp": watermark.isoformat(),
        "collection": settings.mongo_collection,
        "sequence": sequence_payload,
    }

    try:
        s3_client.put_object(
            Bucket=bucket,
            Key=state_key,
            Body=json.dumps(payload).encode("utf-8"),
            ContentType="application/json",
        )
        logger.info(
            "Updated watermark to %s at s3://%s/%s",
            watermark.isoformat(),
            bucket,
            state_key,
        )
    except (ClientError, Boto3Error) as exc:
        logger.error("Failed to persist watermark state: %s", exc)


if __name__ == "__main__":
    main()
