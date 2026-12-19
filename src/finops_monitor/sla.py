"""SLA 평가 및 알림 생성."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from .config import DEFAULT_JOB_NAME, SlaPolicy, iso, parse_iso, utc_now
from .storage import Storage

SLA_ALERT_TYPES = frozenset({"SLA_DURATION", "SLA_REJECT_RATIO", "SLA_DATA_LAG"})


@dataclass(frozen=True)
class SlaFinding:
    alert_type: str
    severity: str
    message: str
    details: dict = field(default_factory=dict)


@dataclass
class SlaReport:
    job_name: str
    policy: SlaPolicy
    checked_at: str
    latest_run: dict | None
    findings: list[SlaFinding]
    created_alerts: list[dict]

    @property
    def breached(self) -> bool:
        return bool(self.findings)

    def to_dict(self) -> dict:
        return {
            "job_name": self.job_name,
            "policy": self.policy.to_dict(),
            "checked_at": self.checked_at,
            "latest_run": self.latest_run,
            "breached": self.breached,
            "findings": [
                {"alert_type": f.alert_type, "severity": f.severity, "message": f.message, "details": f.details}
                for f in self.findings
            ],
            "created_alerts": self.created_alerts,
        }


def evaluate_run(
    policy: SlaPolicy,
    *,
    duration_ms: int,
    records_expected: int,
    records_valid: int,
    skip_reject_ratio: bool = False,
) -> list[SlaFinding]:
    findings: list[SlaFinding] = []
    if duration_ms > policy.max_duration_ms:
        over = duration_ms - policy.max_duration_ms
        findings.append(
            SlaFinding(
                "SLA_DURATION",
                "WARNING",
                f"배치 처리시간이 SLA를 초과했습니다: {duration_ms:,}ms > {policy.max_duration_ms:,}ms (+{over:,}ms)",
                {"duration_ms": duration_ms, "max_duration_ms": policy.max_duration_ms},
            )
        )
    if not skip_reject_ratio and records_expected > 0:
        excluded = max(records_expected - records_valid, 0)
        ratio = excluded / records_expected
        if ratio > policy.max_rejected_ratio:
            findings.append(
                SlaFinding(
                    "SLA_REJECT_RATIO",
                    "WARNING",
                    f"유효 레코드 비율이 SLA 미달입니다: 유효 {records_valid}/{records_expected}건 "
                    f"(제외 {ratio:.1%} > 기준 {policy.max_rejected_ratio:.1%})",
                    {
                        "records_expected": records_expected,
                        "records_valid": records_valid,
                        "excluded_ratio": round(ratio, 4),
                        "max_rejected_ratio": policy.max_rejected_ratio,
                    },
                )
            )
    return findings


def evaluate_data_lag(
    policy: SlaPolicy,
    latest_valid_observed_at: str | None,
    now: datetime,
) -> SlaFinding | None:
    if latest_valid_observed_at is None:
        return SlaFinding(
            "SLA_DATA_LAG",
            "CRITICAL",
            f"유효 데이터가 아직 없습니다 (허용 지연 {policy.max_data_lag_s}초).",
            {"lag_s": None, "max_data_lag_s": policy.max_data_lag_s},
        )
    lag_s = (now - parse_iso(latest_valid_observed_at)).total_seconds()
    if lag_s > policy.max_data_lag_s:
        return SlaFinding(
            "SLA_DATA_LAG",
            "CRITICAL",
            f"최신 유효 데이터가 {lag_s:,.0f}초 지연되었습니다 (SLA {policy.max_data_lag_s}초).",
            {"lag_s": round(lag_s, 1), "max_data_lag_s": policy.max_data_lag_s},
        )
    return None


def check_sla(
    storage: Storage,
    job_name: str = DEFAULT_JOB_NAME,
    now: datetime | None = None,
    run_id: str | None = None,
) -> SlaReport:
    """최신 실행(또는 지정 run_id)의 처리시간·유효비율과 전체 데이터 지연을 점검하고 알림을 생성한다."""
    current = now or utc_now()
    policy = storage.get_policy(job_name) or storage.seed_default_policy(job_name)
    latest = storage.get_run(run_id) if run_id else storage.latest_run(job_name)
    findings: list[SlaFinding] = []
    created: list[dict] = []

    if latest is not None:
        run_findings = evaluate_run(
            policy,
            duration_ms=int(latest["duration_ms"]),
            records_expected=int(latest["records_expected"]),
            records_valid=int(latest["records_valid"]),
            skip_reject_ratio=latest["status"] == "FAILED",
        )
        for finding in run_findings:
            findings.append(finding)
            alert = storage.add_alert(
                run_id=latest["run_id"],
                alert_type=finding.alert_type,
                severity=finding.severity,
                message=finding.message,
                details=finding.details,
                created_at=iso(current),
            )
            if alert is not None:
                created.append(alert)

    lag = evaluate_data_lag(policy, storage.latest_valid_observed_at(job_name), current)
    if lag is not None:
        findings.append(lag)
        alert = storage.add_alert(
            run_id=latest["run_id"] if latest is not None else None,
            alert_type=lag.alert_type,
            severity=lag.severity,
            message=lag.message,
            details=lag.details,
            created_at=iso(current),
        )
        if alert is not None:
            created.append(alert)

    return SlaReport(
        job_name=job_name,
        policy=policy,
        checked_at=iso(current),
        latest_run=latest,
        findings=findings,
        created_alerts=created,
    )
