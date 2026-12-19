"""데이터 정합성 검증기.

수집된 틱에 대해 결측, 비정상 가격(0 이하), 거래량 이상, 지연(신선도),
직전 대비 변동률, 롤링 이력 기반 Z-score 이상치를 검사하고
ERROR가 하나라도 있으면 해당 틱을 격리(REJECTED)한다.
"""

from __future__ import annotations

import math
import statistics
from dataclasses import dataclass, field
from datetime import datetime

from .collector import MarketTick
from .config import ValidationConfig

ERROR = "ERROR"
WARNING = "WARNING"

QUALITY_RULES = frozenset(
    {
        "MISSING_TICK",
        "NULL_PRICE",
        "NON_POSITIVE_PRICE",
        "NULL_VOLUME",
        "NEGATIVE_VOLUME",
        "STALE_DATA",
    }
)
ANOMALY_RULES = frozenset({"CHANGE_RATE_OUTLIER", "ZSCORE_OUTLIER"})


@dataclass(frozen=True)
class ValidationIssue:
    symbol: str
    rule: str
    severity: str
    message: str
    value: float | None = None


@dataclass
class TickEvaluation:
    tick: MarketTick
    accepted: bool
    issues: list[ValidationIssue] = field(default_factory=list)
    change_rate: float | None = None
    zscore: float | None = None


@dataclass
class BatchValidation:
    evaluations: list[TickEvaluation]
    missing_issues: list[ValidationIssue]
    expected_count: int

    @property
    def issues(self) -> list[ValidationIssue]:
        out: list[ValidationIssue] = []
        for ev in self.evaluations:
            out.extend(ev.issues)
        out.extend(self.missing_issues)
        return out

    @property
    def valid_count(self) -> int:
        return sum(1 for ev in self.evaluations if ev.accepted)

    @property
    def rejected_count(self) -> int:
        return sum(1 for ev in self.evaluations if not ev.accepted)

    @property
    def excluded_count(self) -> int:
        """검증 실패로 격리된 틱 + 응답에서 누락된 심볼 수."""
        return self.rejected_count + len(self.missing_issues)

    @property
    def valid_ticks(self) -> list[MarketTick]:
        return [ev.tick for ev in self.evaluations if ev.accepted]

    @property
    def anomaly_issues(self) -> list[ValidationIssue]:
        return [i for i in self.issues if i.rule in ANOMALY_RULES]

    @property
    def quality_issues(self) -> list[ValidationIssue]:
        return [i for i in self.issues if i.rule in QUALITY_RULES]

    @property
    def error_issues(self) -> list[ValidationIssue]:
        return [i for i in self.issues if i.severity == ERROR]


def validate_tick(
    tick: MarketTick,
    history: list[float],
    config: ValidationConfig,
    now: datetime,
) -> TickEvaluation:
    """틱 1건을 검증한다. history는 해당 심볼의 과거 유효 가격(오름차순)."""
    issues: list[ValidationIssue] = []
    price = tick.price
    change_rate: float | None = None
    zscore: float | None = None
    valid_price = False

    if price is None:
        issues.append(ValidationIssue(tick.symbol, "NULL_PRICE", ERROR, "가격이 결측(NULL)입니다."))
    elif not isinstance(price, (int, float)) or math.isnan(price) or math.isinf(price):
        issues.append(ValidationIssue(tick.symbol, "NULL_PRICE", ERROR, f"가격이 유효한 숫자가 아닙니다: {price!r}"))
    elif price <= 0:
        issues.append(
            ValidationIssue(tick.symbol, "NON_POSITIVE_PRICE", ERROR, f"가격이 0 이하입니다: {price}", value=float(price))
        )
    else:
        valid_price = True

    if tick.volume is None:
        issues.append(ValidationIssue(tick.symbol, "NULL_VOLUME", WARNING, "거래량이 결측(NULL)입니다."))
    elif tick.volume < 0:
        issues.append(
            ValidationIssue(tick.symbol, "NEGATIVE_VOLUME", ERROR, f"거래량이 음수입니다: {tick.volume}", value=float(tick.volume))
        )

    age_s = (now - tick.observed_at).total_seconds()
    if age_s > config.stale_after_s:
        issues.append(
            ValidationIssue(
                tick.symbol,
                "STALE_DATA",
                ERROR,
                f"관측 시각이 {age_s:.0f}초 지연되었습니다 (허용 {config.stale_after_s:.0f}초).",
                value=age_s,
            )
        )

    if valid_price:
        window = list(history)[-config.zscore_window :]
        if window:
            prev = window[-1]
            if prev > 0:
                change_rate = (float(price) - prev) / prev
                if abs(change_rate) > config.change_rate_threshold:
                    issues.append(
                        ValidationIssue(
                            tick.symbol,
                            "CHANGE_RATE_OUTLIER",
                            ERROR,
                            f"직전 대비 변동률 {change_rate:+.2%}이 임계치 ±{config.change_rate_threshold:.1%}를 초과했습니다.",
                            value=change_rate,
                        )
                    )
        if len(window) >= config.min_history:
            mean = statistics.fmean(window)
            pstdev = statistics.pstdev(window)
            if pstdev > 0:
                zscore = (float(price) - mean) / pstdev
                if abs(zscore) > config.zscore_threshold:
                    issues.append(
                        ValidationIssue(
                            tick.symbol,
                            "ZSCORE_OUTLIER",
                            ERROR,
                            f"Z-score {zscore:+.2f}가 임계치 ±{config.zscore_threshold:.1f}를 초과했습니다 (평균 {mean:,.4f}).",
                            value=zscore,
                        )
                    )

    accepted = not any(i.severity == ERROR for i in issues)
    return TickEvaluation(tick=tick, accepted=accepted, issues=issues, change_rate=change_rate, zscore=zscore)


def validate_batch(
    ticks: list[MarketTick],
    expected_symbols: list[str],
    history_by_symbol: dict[str, list[float]],
    config: ValidationConfig,
    now: datetime,
) -> BatchValidation:
    """한 사이클 분량 틱 목록과 기대 심볼 목록을 검증한다."""
    evaluations = [
        validate_tick(tick, history_by_symbol.get(tick.symbol, []), config, now) for tick in ticks
    ]
    seen = {tick.symbol for tick in ticks}
    missing_issues: list[ValidationIssue] = []
    for symbol in expected_symbols:
        if symbol not in seen:
            missing_issues.append(
                ValidationIssue(symbol, "MISSING_TICK", ERROR, f"필수 심볼 {symbol}이(가) 이번 수집 응답에 없습니다.")
            )
    return BatchValidation(evaluations=evaluations, missing_issues=missing_issues, expected_count=len(expected_symbols))
