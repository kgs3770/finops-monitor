"""Exponential Backoff + Full Jitter 재시도 정책과 DLQ 서비스."""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from .collector import NonRetryableCollectionError
from .config import RetryConfig

DLQ_PENDING = "PENDING"
DLQ_REPLAYED = "REPLAYED"
DLQ_DISCARDED = "DISCARDED"


@dataclass(frozen=True)
class RetryPolicy:
    """재시도 정책.

    failed_attempt번째 실패 뒤의 대기 상한은
        min(max_delay_s, base_delay_s * multiplier ** (failed_attempt - 1))
    이고, 실제 대기는 [0, 상한] 구간의 균등분포(Full Jitter)다.
    """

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

    @classmethod
    def from_config(cls, cfg: RetryConfig) -> RetryPolicy:
        return cls(
            max_attempts=cfg.max_attempts,
            base_delay_s=cfg.base_delay_s,
            max_delay_s=cfg.max_delay_s,
            multiplier=cfg.multiplier,
        )

    def upper_bound(self, failed_attempt: int) -> float:
        if failed_attempt < 1:
            return 0.0
        return min(self.max_delay_s, self.base_delay_s * (self.multiplier ** (failed_attempt - 1)))

    def delay_for(self, failed_attempt: int, rng: random.Random | None = None) -> float:
        cap = self.upper_bound(failed_attempt)
        generator = rng if rng is not None else random
        return generator.uniform(0.0, cap)


@dataclass
class RetryResult:
    ok: bool
    value: Any = None
    attempts: int = 0
    errors: list[str] = field(default_factory=list)
    delays_s: list[float] = field(default_factory=list)
    non_retryable: bool = False


def execute_with_retry(
    fn: Callable[[], Any],
    policy: RetryPolicy,
    *,
    sleep_fn: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
    on_retry: Callable[[int, float, Exception], None] | None = None,
) -> RetryResult:
    """fn을 최대 policy.max_attempts회까지 재시도한다.

    NonRetryableCollectionError는 즉시 실패로 끝내고, 그 밖의 예외는
    백오프 후 재시도한다.
    """
    errors: list[str] = []
    delays: list[float] = []
    attempts = 0
    while attempts < policy.max_attempts:
        attempts += 1
        try:
            value = fn()
            return RetryResult(ok=True, value=value, attempts=attempts, errors=errors, delays_s=delays)
        except NonRetryableCollectionError as exc:
            errors.append(f"{type(exc).__name__}: {exc}")
            return RetryResult(
                ok=False, value=None, attempts=attempts, errors=errors, delays_s=delays, non_retryable=True
            )
        except Exception as exc:  # noqa: BLE001 - 모든 재시도 가능 오류를 수집해 이력으로 남긴다
            errors.append(f"{type(exc).__name__}: {exc}")
            if attempts >= policy.max_attempts:
                return RetryResult(ok=False, value=None, attempts=attempts, errors=errors, delays_s=delays)
            delay = policy.delay_for(attempts, rng)
            delays.append(delay)
            if on_retry is not None:
                on_retry(attempts, delay, exc)
            sleep_fn(delay)
    return RetryResult(ok=False, value=None, attempts=attempts, errors=errors, delays_s=delays)


@dataclass
class ReplayOutcome:
    ok: bool
    dlq_id: int
    status: str
    new_run_id: str | None
    error: str | None
    message: str

    def to_dict(self) -> dict:
        return {
            "ok": self.ok,
            "dlq_id": self.dlq_id,
            "status": self.status,
            "new_run_id": self.new_run_id,
            "error": self.error,
            "message": self.message,
        }


class DlqService:
    """DLQ 적재·조회·재처리 오케스트레이션."""

    def __init__(self, storage: Any) -> None:
        self.storage = storage

    def enqueue(
        self,
        *,
        run_id: str,
        job_name: str,
        symbol: str | None,
        payload: dict,
        error: str,
        attempts: int,
        created_at: str,
    ) -> int:
        return self.storage.enqueue_dlq(
            run_id=run_id,
            job_name=job_name,
            symbol=symbol,
            payload=payload,
            error=error,
            attempts=attempts,
            created_at=created_at,
        )

    def pending(self, limit: int = 50) -> list[dict]:
        return self.storage.list_dlq(status=DLQ_PENDING, limit=limit)

    def replay(self, dlq_id: int, replay_fn: Callable[[dict], str], *, now_iso: str) -> ReplayOutcome:
        """DLQ 항목 1건을 재처리한다.

        replay_fn은 DLQ 레코드를 받아 새 run_id를 반환해야 하며, 실패 시 예외를 던진다.
        성공하면 REPLAYED, 실패하면 PENDING 상태를 유지하며 last_error를 갱신한다.
        """
        item = self.storage.get_dlq(dlq_id)
        if item is None:
            raise LookupError(f"DLQ 항목을 찾을 수 없습니다: id={dlq_id}")
        if item["status"] != DLQ_PENDING:
            return ReplayOutcome(
                ok=False,
                dlq_id=dlq_id,
                status=item["status"],
                new_run_id=item.get("replay_run_id"),
                error=None,
                message=f"이미 처리된 DLQ 항목입니다 (status={item['status']}).",
            )
        try:
            new_run_id = replay_fn(item)
        except Exception as exc:  # noqa: BLE001 - 재처리 실패를 DLQ에 기록하고 계속 진행
            err = f"{type(exc).__name__}: {exc}"
            self.storage.mark_dlq_retry_failed(dlq_id, err)
            return ReplayOutcome(
                ok=False,
                dlq_id=dlq_id,
                status=DLQ_PENDING,
                new_run_id=None,
                error=err,
                message=f"재처리 실패 — DLQ에 유지합니다: {err}",
            )
        self.storage.mark_dlq_replayed(dlq_id, new_run_id, now_iso)
        return ReplayOutcome(
            ok=True,
            dlq_id=dlq_id,
            status=DLQ_REPLAYED,
            new_run_id=new_run_id,
            error=None,
            message=f"재처리 성공 → run_id={new_run_id}",
        )
