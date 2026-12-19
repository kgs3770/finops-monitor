"""설정 모델과 공용 시간 유틸리티."""

from __future__ import annotations

import os
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime

DEFAULT_JOB_NAME = "market-data-eod"
DEFAULT_DB_URL = "sqlite:///finops_monitor.db"


def normalize_db_url(value: str) -> str:
    """파일 경로면 sqlite URL로, 스킴이 있으면 그대로 돌려준다."""
    if not value:
        return DEFAULT_DB_URL
    if "://" in value:
        return value
    return f"sqlite:///{value}"


def utc_now() -> datetime:
    """UTC aware 현재 시각."""
    return datetime.now(UTC)


def iso(dt: datetime) -> str:
    """datetime을 밀리초 정밀도 UTC ISO-8601(Z) 문자열로 직렬화한다."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_iso(value: str | datetime) -> datetime:
    """ISO-8601(Z 포함) 문자열 또는 datetime을 UTC aware datetime으로 파싱한다."""
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


@dataclass(frozen=True)
class RetryConfig:
    """Exponential Backoff + Full Jitter 재시도 설정."""

    max_attempts: int = 4
    base_delay_s: float = 0.2
    max_delay_s: float = 5.0
    multiplier: float = 2.0

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts는 1 이상이어야 합니다.")
        if self.base_delay_s < 0:
            raise ValueError("base_delay_s는 0 이상이어야 합니다.")
        if self.max_delay_s < self.base_delay_s:
            raise ValueError("max_delay_s는 base_delay_s 이상이어야 합니다.")
        if self.multiplier < 1:
            raise ValueError("multiplier는 1 이상이어야 합니다.")


@dataclass(frozen=True)
class ValidationConfig:
    """데이터 정합성 검증 임계치."""

    zscore_threshold: float = 5.0
    zscore_window: int = 20
    min_history: int = 5
    change_rate_threshold: float = 0.05
    stale_after_s: float = 120.0


@dataclass(frozen=True)
class SlaPolicy:
    """배치 작업별 SLA 정책 (DB의 sla_policy 테이블에 저장)."""

    job_name: str = DEFAULT_JOB_NAME
    max_duration_ms: int = 3000
    max_data_lag_s: int = 300
    max_rejected_ratio: float = 0.20
    updated_at: str | None = None

    def __post_init__(self) -> None:
        if self.max_duration_ms <= 0:
            raise ValueError("max_duration_ms는 양수여야 합니다.")
        if self.max_data_lag_s <= 0:
            raise ValueError("max_data_lag_s는 양수여야 합니다.")
        if not 0.0 <= self.max_rejected_ratio <= 1.0:
            raise ValueError("max_rejected_ratio는 0~1 사이여야 합니다.")

    def to_dict(self) -> dict:
        return {
            "job_name": self.job_name,
            "max_duration_ms": self.max_duration_ms,
            "max_data_lag_s": self.max_data_lag_s,
            "max_rejected_ratio": self.max_rejected_ratio,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class AppConfig:
    """애플리케이션 실행 설정."""

    db_url: str = DEFAULT_DB_URL
    job_name: str = DEFAULT_JOB_NAME
    source: str = "sim"
    seed: int = 7
    retry: RetryConfig = field(default_factory=RetryConfig)
    validation: ValidationConfig = field(default_factory=ValidationConfig)

    @classmethod
    def from_env(cls, **overrides: object) -> AppConfig:
        """환경변수(FINOPS_*)와 명시적 오버라이드로 설정을 만든다."""
        env_db = os.environ.get("FINOPS_DB_URL")
        if not env_db:
            env_path = os.environ.get("FINOPS_DB_PATH")
            env_db = f"sqlite:///{env_path}" if env_path else DEFAULT_DB_URL
        base = cls(
            db_url=normalize_db_url(env_db),
            job_name=os.environ.get("FINOPS_JOB_NAME", DEFAULT_JOB_NAME),
            source=os.environ.get("FINOPS_SOURCE", "sim"),
            seed=int(os.environ.get("FINOPS_SEED", "7")),
        )
        clean = {k: v for k, v in overrides.items() if v is not None}
        if not clean:
            return base
        return replace(base, **clean)
