import json
import logging
from collections import defaultdict
from dataclasses import dataclass
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any, DefaultDict, Dict, Iterable, Iterator, List, Optional, Tuple

import boto3 # AWS 서비스를 위한 Python API를 제공하는 SDK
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
class ParquetArtifact: # Parquet 파일 단위를 표현하는 객체
    partition_time: datetime # 파티셔닝 기준(UTC, 시간 단위)
    payload: bytes # Parquet 파일의 바이너리 데이터
    record_count: int # 포함된 레코드 개수

# INFO 레벨 이상 메시지만 출력하도록 콘솔 로그 형식 설정
def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )

# 배치 단위로 데이터 읽기 #
# 1. collection.find()로 커서 생성
# 2. 문서를 하나씩 읽어 batch_size만큼 쌓으면 yield
# 3. 마지막 잔여 batch도 yield
# 4. 종료 시 cursor.close()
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

# Parquet 변환 #
# 1. 각 배치마다 _normalize_batch() 호출 → ObjectId, Decimal 등 변환
# 2. Pandas로 DataFrame 변환 (json_normalize)
# 3. Timestamp(시간 단위)로 그룹핑
# 4. 각 그룹마다 PyArrow ParquetWriter로 in-memory Parquet 작성
# 5. 결과를 ParquetArtifact 리스트로 반환
# 6. 동시에 max_timestamp 추출 (가장 최근 문서의 timestamp)
def convert_to_partitioned_parquet(
    batches: Iterable[List[Dict[str, Any]]],
    *,
    compression: str,
) -> Tuple[List[ParquetArtifact], Optional[datetime]]:
    sinks: Dict[datetime, pa.BufferOutputStream] = {}
    writers: Dict[datetime, pq.ParquetWriter] = {}
    record_counts: DefaultDict[datetime, int] = defaultdict(int)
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

            if "timestamp" not in frame.columns:
                raise SettingsError("Partitioning by document timestamp requires a 'timestamp' field")

            frame["_timestamp_dt"] = pd.to_datetime(
                frame["timestamp"], utc=True, errors="coerce"
            )
            frame = frame.dropna(subset=["_timestamp_dt"])
            if frame.empty:
                logger.warning("Skipping batch with no valid timestamp values")
                continue

            # Redshift 조회를 위해 S3 경로를 이벤트 발생 시각(UTC) 기준 시간 단위로 정렬
            frame["_partition_time"] = frame["_timestamp_dt"].dt.floor("H")
            frame = frame.dropna(subset=["_partition_time"])
            if frame.empty:
                logger.warning("Skipping batch with no partitionable timestamps after flooring to hour")
                continue

            for partition_time, partition_frame in frame.groupby("_partition_time"):
                if pd.isna(partition_time):
                    logger.warning("Skipping records with missing partition timestamp")
                    continue

                partition_dt = partition_time.to_pydatetime()
                if partition_dt.tzinfo is None:
                    partition_dt = partition_dt.replace(tzinfo=timezone.utc)
                else:
                    partition_dt = partition_dt.astimezone(timezone.utc)

                partition_frame = partition_frame.drop(columns=["_partition_time"])
                partition_frame["timestamp"] = partition_frame["_timestamp_dt"].apply(
                    _timestamp_to_iso8601
                )
                partition_frame = partition_frame.drop(columns=["_timestamp_dt"])
                table = pa.Table.from_pandas(partition_frame, preserve_index=False)

                writer = writers.get(partition_dt)
                if writer is None:
                    sink = pa.BufferOutputStream()
                    writer = pq.ParquetWriter(
                        sink,
                        table.schema,
                        compression=compression,
                        use_deprecated_int96_timestamps=False,
                    )
                    sinks[partition_dt] = sink
                    writers[partition_dt] = writer

                writer.write_table(table)
                record_counts[partition_dt] += len(table)

    finally:
        for writer in writers.values():
            writer.close()

    artifacts: List[ParquetArtifact] = []
    for partition_time, sink in sinks.items():
        payload = sink.getvalue().to_pybytes()
        artifacts.append(
            ParquetArtifact(
                partition_time=partition_time,
                payload=payload,
                record_count=record_counts[partition_time],
            )
        )

    return artifacts, max_timestamp

# MongoDB 특유 타입 정리용 함수 # 
# 한 batch 전체를 sanitize 적용
def _normalize_batch(batch: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    normalized: List[Dict[str, Any]] = []
    for document in batch:
        normalized.append(_sanitize(document))
    return normalized

# ObjectId → str, Decimal128 → float, dict/list 재귀 변환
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

# 각 문서의 timestamp 필드에서 가장 최신값을 찾아 반환 -> ETL 워터마크로 사용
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

# datetime 타입을 문자열로 변환 #
def _timestamp_to_iso8601(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.isoformat().replace("+00:00", "Z")


# 쿼리를 조합해서 처리해야 할 데이터 범위 결정 #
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
        clauses.append({"timestamp": {"$gte": _timestamp_to_iso8601(threshold)}})

    if last_successful_timestamp is not None:
        clauses.append({"timestamp": {"$gt": _timestamp_to_iso8601(last_successful_timestamp)}})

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
        "last_successful_timestamp": _timestamp_to_iso8601(watermark),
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

## 메인 파이프라인 함수 ##
def run_etl(settings: Settings) -> None:
    execution_time = datetime.now(timezone.utc) # 1. 실행 시간 기록

    s3_client = boto3.client("s3", region_name=settings.aws_region) # 2. S3 클라이언트 생성

    state_timestamp, sequence_state = load_state_watermark(s3_client, settings) # 3. 이전 워터마크 로드 (마지막으로 성공한 timestamp + 파일 시퀀스 정보)

    effective_query = build_effective_query( # 4. MongoDB 쿼리 구성 : 기본 쿼리 + 시간 조건(timestamp > last_successful_timestamp)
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

    # MongoDB 연결
    with MongoClient(settings.mongo_uri) as client:
        collection = client[settings.mongo_database][settings.mongo_collection]

        batches = stream_batches( # 5. 배치 단위로 데이터 읽기 : generator로 stream 처리 (메모리 효율적)
            collection=collection,
            query=effective_query,
            projection=settings.mongo_projection,
            batch_size=settings.batch_size,
        )

        artifacts, max_timestamp = convert_to_partitioned_parquet( # 6. Parquet 변환 : 데이터 normalize → 시간 단위 Parquet 생성 → 최대 timestamp 계산 (워터마크 갱신용)
            batches,
            compression=settings.parquet_compression,
        )
        logger.info(artifacts)
    if not artifacts:
        logger.warning("No documents matched the query; skipping S3 upload")
        return

    logger.info("Preparing upload for %s partition(s)", len(artifacts))

    sequences = dict(sequence_state)

    for artifact in sorted(artifacts, key=lambda a: a.partition_time): # 8. S3 업로드
        partition_key = artifact.partition_time.isoformat()

        current_sequence = sequences.get(partition_key, 0)
        sequence = str(current_sequence).zfill(settings.filename_sequence_width)
        sequences[partition_key] = current_sequence + 1

        key = settings.render_s3_key(
            reference_time=artifact.partition_time,
            context={
                "sequence": sequence,
                "partition_key": partition_key,
            },
        )

        logger.info(
            "Uploading %s records for partition %s to s3://%s/%s",
            artifact.record_count,
            partition_key,
            settings.s3_bucket,
            key,
        )

        s3_client.put_object(Bucket=settings.s3_bucket, Key=key, Body=artifact.payload)

    logger.info("Upload complete")

    if max_timestamp is not None: # 9. 워터마크 갱신
        persist_state_watermark(
            s3_client=s3_client,
            settings=settings,
            watermark=max_timestamp,
            sequences=sequences,
        )

def main() -> None:
    configure_logging()
    try:
        settings = load_settings()
    except SettingsError as exc:
        logger.error("%s", exc)
        raise SystemExit(1) from exc

    run_etl(settings)

if __name__ == "__main__":
    main()
