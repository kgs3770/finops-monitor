from dataclasses import replace
from datetime import UTC, timedelta

from finops_monitor.config import SlaPolicy
from finops_monitor.sla import check_sla, evaluate_data_lag, evaluate_run

POLICY = SlaPolicy(job_name="market-data-eod", max_duration_ms=3000, max_data_lag_s=300, max_rejected_ratio=0.2)


def test_evaluate_run_within_sla_has_no_findings():
    assert evaluate_run(POLICY, duration_ms=2999, records_expected=8, records_valid=8) == []
    assert evaluate_run(POLICY, duration_ms=3000, records_expected=8, records_valid=7) == []


def test_evaluate_run_duration_breach():
    findings = evaluate_run(POLICY, duration_ms=4200, records_expected=8, records_valid=8)
    assert [f.alert_type for f in findings] == ["SLA_DURATION"]
    assert findings[0].severity == "WARNING"
    assert "4,200ms" in findings[0].message
    assert findings[0].details["duration_ms"] == 4200


def test_evaluate_run_reject_ratio_breach_and_skip_flag():
    findings = evaluate_run(POLICY, duration_ms=100, records_expected=8, records_valid=6)
    assert [f.alert_type for f in findings] == ["SLA_REJECT_RATIO"]
    assert findings[0].details["excluded_ratio"] == 0.25

    skipped = evaluate_run(POLICY, duration_ms=100, records_expected=8, records_valid=0, skip_reject_ratio=True)
    assert skipped == []


def test_evaluate_data_lag_cases():
    now = check_time()
    assert evaluate_data_lag(POLICY, None, now).severity == "CRITICAL"
    assert evaluate_data_lag(POLICY, "2026-12-20T05:55:00.000Z", now) is None  # 300초 정확히는 미초과
    finding = evaluate_data_lag(POLICY, "2026-12-20T05:50:00.000Z", now)
    assert finding is not None and finding.alert_type == "SLA_DATA_LAG"
    assert finding.details["lag_s"] == 600.0


def check_time():
    from datetime import datetime

    return datetime(2026, 12, 20, 6, 0, 0, tzinfo=UTC)


def test_check_sla_clean_run_then_data_lag_breach(storage, pipeline, clock):
    res = pipeline.run_cycle(scenario="normal")
    assert res.status == "SUCCESS"
    report = check_sla(storage, "market-data-eod", now=clock() + timedelta(milliseconds=res.duration_ms))
    assert report.breached is False
    assert report.created_alerts == []
    assert report.latest_run["run_id"] == res.run_id

    # 400초 경과 → 데이터 지연 SLA(300초) 위반
    later = clock() + timedelta(seconds=400 + res.duration_ms / 1000)
    report2 = check_sla(storage, "market-data-eod", now=later)
    assert report2.breached is True
    assert [f.alert_type for f in report2.findings] == ["SLA_DATA_LAG"]
    assert len(report2.created_alerts) == 1
    assert report2.created_alerts[0]["severity"] == "CRITICAL"
    assert report2.created_alerts[0]["run_id"] == res.run_id

    # 같은 시각에 다시 점검해도 알림이 중복 생성되지 않는다
    report3 = check_sla(storage, "market-data-eod", now=later)
    assert report3.breached is True
    assert report3.created_alerts == []
    assert len(storage.list_alerts()) == 1


def test_check_sla_no_runs_reports_missing_data(storage):
    report = check_sla(storage, "market-data-eod", now=check_time())
    assert report.latest_run is None
    assert report.breached is True
    assert [f.alert_type for f in report.findings] == ["SLA_DATA_LAG"]
    assert "유효 데이터가 아직 없습니다" in report.findings[0].message
    assert len(report.created_alerts) == 1
    assert report.created_alerts[0]["run_id"] is None


def test_check_sla_detects_duration_and_ratio_on_latest_run(storage, pipeline, clock):
    storage.upsert_policy(replace(POLICY, max_duration_ms=100, max_rejected_ratio=0.1))
    res = pipeline.run_cycle(scenario="normal")
    report = check_sla(storage, "market-data-eod", now=clock() + timedelta(seconds=1))
    types = {f.alert_type for f in report.findings}
    assert "SLA_DURATION" in types
    assert "SLA_REJECT_RATIO" not in types  # 정상 데이터(8/8)라 제외 비율 위반 없음
    assert res.sla_breached is True
    assert report.latest_run["sla_breached"] == 1
