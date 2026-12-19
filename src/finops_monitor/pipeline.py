"""배치 수집 파이프라인 오케스트레이션.

수집(재시도) → 검증(격리) → 저장 → 이상/품질 알림 → SLA 평가 → (실패 시) DLQ 적재
그리고 DLQ 재처리(replay) 흐름을 담당한다.
"""

from __future__ import annotations

import random
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from .collector import SCENARIOS, CollectionError, build_feed
from .config import AppConfig, iso, utc_now
from .retry_dlq import DlqService, ReplayOutcome, RetryPolicy, RetryResult, execute_with_retry
from .sla import check_sla
from .storage import Storage
from .validator import ERROR, ValidationIssue, validate_batch

Clock = Callable[[], datetime]
SleepFn = Callable[[float], None]


@dataclass
class BatchResult:
    run_id: str
    cycle: int
    scenario: str
    effective_scenario: str
    status: str
    attempts: int
    duration_ms: int
    records_expected: int
    records_fetched: int
    records_valid: int
    records_rejected: int
    sla_breached: bool = False
    issues: list[ValidationIssue] = field(default_factory=list)
    alerts: list[dict] = field(default_factory=list)
    dlq_id: int | None = None
    errors: list[str] = field(default_factory=list)
    delays_s: list[float] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "cycle": self.cycle,
            "scenario": self.scenario,
            "effective_scenario": self.effective_scenario,
            "status": self.status,
            "attempts": self.attempts,
            "duration_ms": self.duration_ms,
            "records_expected": self.records_expected,
            "records_fetched": self.records_fetched,
            "records_valid": self.records_valid,
            "records_rejected": self.records_rejected,
            "sla_breached": self.sla_breached,
            "dlq_id": self.dlq_id,
            "errors": list(self.errors),
            "delays_s": [round(d, 4) for d in self.delays_s],
            "alerts": [
                {"id": a.get("id"), "alert_type": a.get("alert_type"), "severity": a.get("severity"), "message": a.get("message")}
                for a in self.alerts
            ],
            "issues": [
                {"symbol": i.symbol, "rule": i.rule, "severity": i.severity, "message": i.message, "value": i.value}
                for i in self.issues
            ],
        }


def _new_run_id(job_name: str, cycle: int) -> str:
    return f"{job_name}-c{cycle:04d}-{uuid.uuid4().hex[:8]}"


class MarketBatchPipeline:
    """금융 시세 배치 파이프라인."""

    def __init__(
        self,
        storage: Storage,
        config: AppConfig,
        *,
        clock: Clock = utc_now,
        sleep_fn: SleepFn = time.sleep,
        rng: random.Random | None = None,
    ) -> None:
        self.storage = storage
        self.config = config
        self.clock = clock
        self.sleep_fn = sleep_fn
        self.rng = rng or random.Random(config.seed)
        self.dlq = DlqService(storage)
        storage.init_schema()
        storage.seed_default_policy(config.job_name)

    # ------------------------------------------------------------------ 배치 1사이클
    def run_cycle(
        self,
        *,
        scenario: str = "normal",
        cycle: int | None = None,
        trigger: str = "cli",
        source: str | None = None,
        enqueue_dlq_on_failure: bool = True,
        job_name: str | None = None,
    ) -> BatchResult:
        cfg = self.config
        job = job_name or cfg.job_name
        source = source or cfg.source
        if source == "sim" and scenario not in SCENARIOS:
            raise ValueError(f"지원하지 않는 시나리오입니다: {scenario}")
        if cycle is None:
            cycle = self.storage.next_cycle(job)
        run_id = _new_run_id(job, cycle)
        started_at = self.clock()

        last_prices = self.storage.latest_valid_prices() if source == "sim" else None
        feed = build_feed(source, scenario=scenario, seed=cfg.seed, cycle=cycle, last_prices=last_prices)
        expected_symbols = feed.expected_symbols()
        policy = RetryPolicy.from_config(cfg.retry)
        retry_events: list[dict] = []

        def on_retry(attempt: int, delay: float, exc: Exception) -> None:
            retry_events.append(
                {"attempt": attempt, "delay_s": round(delay, 4), "error": f"{type(exc).__name__}: {exc}"}
            )

        t0 = time.monotonic()
        result: RetryResult = execute_with_retry(
            lambda: feed.fetch(started_at),
            policy,
            sleep_fn=self.sleep_fn,
            rng=self.rng,
            on_retry=on_retry,
        )
        processing_ms = (time.monotonic() - t0) * 1000.0
        sim_latency_ms = sum(getattr(feed, "attempt_latencies_ms", []) or [])
        duration_ms = int(round(sim_latency_ms + processing_ms))
        finished_at = started_at + timedelta(milliseconds=duration_ms)
        effective_scenario = getattr(feed, "scenario", scenario)
        scenario_label = scenario if scenario == effective_scenario else f"{scenario}:{effective_scenario}"

        if not result.ok:
            return self._handle_failure(
                run_id=run_id,
                job=job,
                source=source,
                scenario=scenario,
                effective_scenario=effective_scenario,
                scenario_label=scenario_label,
                cycle=cycle,
                trigger=trigger,
                started_at=started_at,
                finished_at=finished_at,
                duration_ms=duration_ms,
                result=result,
                expected_symbols=expected_symbols,
                enqueue_dlq=enqueue_dlq_on_failure,
                retry_events=retry_events,
            )

        # ---- 수집 성공: 검증 → 저장 → 알림 → SLA
        ticks = result.value
        history_by_symbol = {
            sym: self.storage.price_history(sym, limit=cfg.validation.zscore_window) for sym in expected_symbols
        }
        validation = validate_batch(ticks, expected_symbols, history_by_symbol, cfg.validation, started_at)
        records_fetched = len(ticks)
        records_valid = validation.valid_count
        records_rejected = validation.excluded_count

        if records_rejected > 0:
            status = "PARTIAL"
        elif result.attempts > 1:
            status = "RECOVERED"
        else:
            status = "SUCCESS"

        self.storage.insert_run(
            run_id=run_id,
            job_name=job,
            source_mode=source,
            scenario=scenario_label,
            cycle=cycle,
            trigger_type=trigger,
            started_at=iso(started_at),
            finished_at=iso(finished_at),
            duration_ms=duration_ms,
            attempt_count=result.attempts,
            records_expected=len(expected_symbols),
            records_fetched=records_fetched,
            records_valid=records_valid,
            records_rejected=records_rejected,
            status=status,
        )

        tick_rows = []
        for ev in validation.evaluations:
            t = ev.tick
            tick_rows.append(
                {
                    "run_id": run_id,
                    "symbol": t.symbol,
                    "name": t.name,
                    "asset_class": t.asset_class,
                    "currency": t.currency,
                    "price": t.price,
                    "volume": t.volume,
                    "change_rate": ev.change_rate,
                    "zscore": ev.zscore,
                    "observed_at": iso(t.observed_at),
                    "collected_at": iso(t.collected_at),
                    "source": t.source,
                    "status": "VALID" if ev.accepted else "REJECTED",
                }
            )
        self.storage.insert_ticks(tick_rows)
        for issue in validation.issues:
            self.storage.insert_issue(
                run_id=run_id,
                symbol=issue.symbol,
                rule=issue.rule,
                severity=issue.severity,
                message=issue.message,
                value=issue.value,
                created_at=iso(finished_at),
            )

        alerts: list[dict] = []

        anomaly_issues = validation.anomaly_issues
        if anomaly_issues:
            symbols = sorted({i.symbol for i in anomaly_issues})
            alert = self.storage.add_alert(
                run_id=run_id,
                alert_type="ANOMALY",
                severity="WARNING",
                message=f"이상치 탐지로 {len(symbols)}개 심볼을 격리했습니다: {', '.join(symbols)}",
                details={
                    "symbols": symbols,
                    "issues": [
                        {"symbol": i.symbol, "rule": i.rule, "message": i.message, "value": i.value}
                        for i in anomaly_issues
                    ],
                },
                created_at=iso(finished_at),
            )
            if alert is not None:
                alerts.append(alert)

        quality_issues = [i for i in validation.quality_issues if i.severity == ERROR]
        if quality_issues:
            symbols = sorted({i.symbol for i in quality_issues})
            alert = self.storage.add_alert(
                run_id=run_id,
                alert_type="DATA_QUALITY",
                severity="WARNING",
                message=f"데이터 품질 오류 {len(quality_issues)}건이 감지되었습니다: {', '.join(symbols)}",
                details={
                    "rules": sorted({i.rule for i in quality_issues}),
                    "issues": [
                        {"symbol": i.symbol, "rule": i.rule, "message": i.message, "value": i.value}
                        for i in quality_issues
                    ],
                },
                created_at=iso(finished_at),
            )
            if alert is not None:
                alerts.append(alert)

        report = check_sla(self.storage, job, now=finished_at, run_id=run_id)
        alerts.extend(report.created_alerts)
        sla_breached = any(f.alert_type.startswith("SLA_") for f in report.findings)
        if sla_breached:
            self.storage.update_run_sla(run_id, True)

        return BatchResult(
            run_id=run_id,
            cycle=cycle,
            scenario=scenario,
            effective_scenario=effective_scenario,
            status=status,
            attempts=result.attempts,
            duration_ms=duration_ms,
            records_expected=len(expected_symbols),
            records_fetched=records_fetched,
            records_valid=records_valid,
            records_rejected=records_rejected,
            sla_breached=sla_breached,
            issues=validation.issues,
            alerts=alerts,
            dlq_id=None,
            errors=result.errors,
            delays_s=result.delays_s,
        )

    def _handle_failure(
        self,
        *,
        run_id: str,
        job: str,
        source: str,
        scenario: str,
        effective_scenario: str,
        scenario_label: str,
        cycle: int,
        trigger: str,
        started_at: datetime,
        finished_at: datetime,
        duration_ms: int,
        result: RetryResult,
        expected_symbols: list[str],
        enqueue_dlq: bool,
        retry_events: list[dict],
    ) -> BatchResult:
        error_msg = result.errors[-1] if result.errors else "unknown collection error"
        self.storage.insert_run(
            run_id=run_id,
            job_name=job,
            source_mode=source,
            scenario=scenario_label,
            cycle=cycle,
            trigger_type=trigger,
            started_at=iso(started_at),
            finished_at=iso(finished_at),
            duration_ms=duration_ms,
            attempt_count=result.attempts,
            records_expected=len(expected_symbols),
            records_fetched=0,
            records_valid=0,
            records_rejected=len(expected_symbols),
            status="FAILED",
            error_message=error_msg[:500],
        )
        alerts: list[dict] = []
        dlq_id: int | None = None
        if enqueue_dlq:
            payload = {
                "job_name": job,
                "cycle": cycle,
                "source": source,
                "original_scenario": scenario_label,
                "expected_symbols": expected_symbols,
            }
            dlq_id = self.storage.enqueue_dlq(
                run_id=run_id,
                job_name=job,
                symbol=None,
                payload=payload,
                error=error_msg,
                attempts=result.attempts,
                created_at=iso(finished_at),
            )
            alert = self.storage.add_alert(
                run_id=run_id,
                alert_type="PERMANENT_FAILURE",
                severity="CRITICAL",
                message=f"수집이 {result.attempts}회 재시도 후 최종 실패하여 DLQ(#{dlq_id})에 적재되었습니다: {error_msg}",
                details={"dlq_id": dlq_id, "attempts": result.attempts, "errors": result.errors},
                created_at=iso(finished_at),
            )
            if alert is not None:
                alerts.append(alert)
        report = check_sla(self.storage, job, now=finished_at, run_id=run_id)
        alerts.extend(report.created_alerts)
        sla_breached = any(f.alert_type.startswith("SLA_") for f in report.findings)
        if sla_breached:
            self.storage.update_run_sla(run_id, True)
        return BatchResult(
            run_id=run_id,
            cycle=cycle,
            scenario=scenario,
            effective_scenario=effective_scenario,
            status="FAILED",
            attempts=result.attempts,
            duration_ms=duration_ms,
            records_expected=len(expected_symbols),
            records_fetched=0,
            records_valid=0,
            records_rejected=len(expected_symbols),
            sla_breached=sla_breached,
            issues=[],
            alerts=alerts,
            dlq_id=dlq_id,
            errors=result.errors,
            delays_s=result.delays_s,
        )

    # ------------------------------------------------------------------ DLQ 재처리
    def replay_dlq(self, *, dlq_id: int | None = None, replay_all: bool = False) -> list[ReplayOutcome]:
        if dlq_id is not None:
            item = self.storage.get_dlq(dlq_id)
            if item is None:
                raise LookupError(f"DLQ 항목을 찾을 수 없습니다: id={dlq_id}")
            items = [item]
        elif replay_all:
            items = self.storage.list_dlq(status="PENDING", limit=200)
        else:
            raise ValueError("dlq_id 또는 replay_all 중 하나를 지정해야 합니다.")

        outcomes: list[ReplayOutcome] = []
        for item in items:

            def replay_fn(dlq_item: dict) -> str:
                payload = dlq_item.get("payload") or {}
                source = payload.get("source", "sim")
                cycle = self.storage.next_cycle(self.config.job_name)
                res = self.run_cycle(
                    scenario="normal",
                    cycle=cycle,
                    trigger="dlq_replay",
                    source=source,
                    enqueue_dlq_on_failure=False,
                )
                if res.status == "FAILED":
                    raise CollectionError(res.errors[-1] if res.errors else "replay collection failed")
                return res.run_id

            outcomes.append(self.dlq.replay(item["id"], replay_fn, now_iso=iso(self.clock())))
        return outcomes
