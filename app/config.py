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
    mongo_query: Dict[str, Any] # MongoDB 쿼리 필터
    mongo_projection: Optional[Dict[str, int]] # MongoDB projection
    batch_size: int # MongoDB 커서 batch size
    s3_bucket: str
    s3_prefix: str
    output_filename_template: str
    output_timezone: str # 출력 타임존 (기본 UTC)
    output_timestamp_format: str # 타임스탬프 포맷 ("%Y%m%dT%H%M%SZ")
    parquet_compression: str # parquet 압축 방식(snappy, gzip, brotli 등)
    aws_region: Optional[str]
    lookback_seconds: Optional[int] # 누락 방지를 위한 lookback window
    s3_key_template: Optional[str]
    state_s3_bucket: Optional[str] # 워터마크(ETL 상태) 저장용 S3 버킷
    state_s3_key: Optional[str] # 워터마크 파일 경로
    filename_sequence_width: int # 파일 이름 내 시퀀스 자리수

    # S3 업로드 경로 생성
    # reference_time(기준 시각)을 output_timezone에 맞게 변환한 뒤
    # output_filename_template / s3_key_template에 context를 채워 넣는다.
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
            # sequence, partition_key 등 추가 템플릿 변수를 병합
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


# 전체 설정 로더 #
# 1. 필수 env (MONGO_URI, MONGO_DATABASE, MONGO_COLLECTION, S3_BUCKET) 확인
# 2. 나머지 optional 값들을 _load_* 함수로 로드
# 3. Settings 객체 생성 및 반환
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
        filename_sequence_width=_load_int_env("FILENAME_SEQUENCE_WIDTH", default=5),
        output_timezone=_load_timezone_env("OUTPUT_TIMEZONE", default="UTC"),
    )

    return settings

# 환경변수에서 JSON 문자열을 읽어서 Python dict로 변환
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

# 환경변수에서 projection 설정을 불러옴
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

# 정수형 환경변수를 안전하게 로드 - 필수 int, 없으면 기본값 반환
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

# 정수형 환경변수를 안전하게 로드 - 선택적 int, 없으면 None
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

# 시간대 환경변수 검증
def _load_timezone_env(name: str, *, default: str) -> str:
    value = os.getenv(name, default)
    try:
        ZoneInfo(value)
    except ZoneInfoNotFoundError as exc:
        raise SettingsError(f"Invalid timezone '{value}' for {name}") from exc
    return value

class SettingsError(RuntimeError): # 설정 로딩 관련 전용 예외 타입 정의
    pass
