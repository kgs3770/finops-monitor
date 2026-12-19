import json
from dataclasses import replace
from datetime import timedelta

from finops_monitor.config import iso
from finops_monitor.sla import check_sla


def alert_types(res):
    return {a["alert_type"] for a in res.alerts}


def test_normal_cycle_succeeds_end_to_end(pipeline, storage):
    res = pipeline.run_cycle(scenario="normal")
    assert res.status == "SUCCESS"
    assert res.effective_scenario == "normal"
    assert res.attempts == 1
    assert res.records_expected == 8
    assert res.records_fetched == 8
    assert res.records_valid == 8
    assert res.records_rejected == 0
    assert res.sla_breached is False
    assert res.alerts == []
    assert res.issues == []
    assert res.errors == []
    assert res.dlq_id is None
    assert res.duration_ms > 0

    run = storage.get_run(res.run_id)
    assert run["status"] == "SUCCESS"
    assert run["records_valid"] == 8
    assert run["attempt_count"] == 1
    assert run["sla_breached"] == 0
    assert storage.list_dlq(status="PENDING") == []
    assert len(storage.price_history("USDKRW")) == 1
    assert storage.list_issues(res.run_id) == []
    assert storage.list_alerts() == []


def test_transient_failure_recovers_via_retry(pipeline, no_sleep):
    res = pipeline.run_cycle(scenario="transient")
    assert res.status == "RECOVERED"
    assert res.attempts == 3
    assert len(res.errors) == 2
    assert len(res.delays_s) == 2
    assert len(no_sleep.calls) == 2
    assert no_sleep.calls[0] <= 0.001 and no_sleep.calls[1] <= 0.002  # fast_config: base 1ms, x2
    assert res.records_valid == 8
    assert res.alerts == []
    assert res.sla_breached is False
    assert res.dlq_id is None
    run = pipeline.storage.get_run(res.run_id)
    assert run["status"] == "RECOVERED"
    assert run["attempt_count"] == 3


def test_permanent_failure_enqueues_dlq_and_replay_recovers(pipeline, storage, clock):
    res = pipeline.run_cycle(scenario="permanent")
    assert res.status == "FAILED"
    assert res.attempts == 4  # fast_config max_attempts
    assert res.records_valid == 0
    assert res.dlq_id is not None
    assert "PERMANENT_FAILURE" in alert_types(res)

    run = storage.get_run(res.run_id)
    assert run["status"] == "FAILED"
    assert run["records_valid"] == 0
    assert run["error_message"] and "503" in run["error_message"]

    pending = storage.list_dlq(status="PENDING")
    assert len(pending) == 1
    item = pending[0]
    assert item["id"] == res.dlq_id
    assert item["run_id"] == res.run_id
    assert item["attempts"] == 4
    assert item["payload"]["job_name"] == "market-data-eod"
    assert item["payload"]["source"] == "sim"
    assert "503" in item["error"]

    # 재처리: 업스트림 복구를 가정하고 normal 시나리오로 다시 수집한다
    clock.advance(seconds=60)
    outcomes = pipeline.replay_dlq(dlq_id=res.dlq_id)
    assert len(outcomes) == 1
    outcome = outcomes[0]
    assert outcome.ok is True
    assert outcome.status == "REPLAYED"
    assert outcome.new_run_id is not None

    dlq_after = storage.get_dlq(res.dlq_id)
    assert dlq_after["status"] == "REPLAYED"
    assert dlq_after["replay_run_id"] == outcome.new_run_id
    assert dlq_after["replayed_at"] is not None
    assert storage.list_dlq(status="PENDING") == []

    replay_run = storage.get_run(outcome.new_run_id)
    assert replay_run["status"] == "SUCCESS"
    assert replay_run["trigger_type"] == "dlq_replay"
    assert replay_run["records_valid"] == 8
    assert len(storage.price_history("USDKRW")) == 1

    # 이미 처리된 항목은 다시 재처리하지 않는다
    again = pipeline.replay_dlq(dlq_id=res.dlq_id)
    assert again[0].ok is False


def test_anomaly_detection_quarantines_outlier(pipeline, storage):
    for _ in range(5):
        assert pipeline.run_cycle(scenario="normal").status == "SUCCESS"

    res = pipeline.run_cycle(scenario="anomaly")
    assert res.status == "PARTIAL"
    assert res.effective_scenario == "anomaly"
    assert res.records_valid == 7
    assert res.records_rejected == 1
    assert "ANOMALY" in alert_types(res)
    assert res.sla_breached is False  # 1/8 = 12.5% ≤ 20%

    rules = {(i.symbol, i.rule) for i in res.issues}
    assert ("USDKRW", "CHANGE_RATE_OUTLIER") in rules
    assert ("USDKRW", "ZSCORE_OUTLIER") in rules

    # 격리된 틱은 REJECTED 상태로 감사 보존되며 유효 이력에는 들어가지 않는다
    series = storage.tick_series(limit_per_symbol=20)["USDKRW"]
    rejected = [p for p in series if p["st"] == "REJECTED"]
    assert len(rejected) == 1
    assert rejected[0]["z"] is not None and abs(rejected[0]["z"]) > 5.0
    history = storage.price_history("USDKRW", limit=50)
    assert len(history) == 5  # 정상 5회만 포함
    assert all(p != rejected[0]["p"] for p in history)
    assert max(history) < rejected[0]["p"]

    anomaly_alert = [a for a in res.alerts if a["alert_type"] == "ANOMALY"][0]
    assert anomaly_alert["details"]["symbols"] == ["USDKRW"]


def test_missing_and_null_data_triggers_quality_and_ratio_sla(pipeline, storage):
    res = pipeline.run_cycle(scenario="missing")
    assert res.status == "PARTIAL"
    assert res.records_expected == 8
    assert res.records_fetched == 7
    assert res.records_valid == 6
    assert res.records_rejected == 2  # EURKRW NULL + KOSDAQ 누락
    assert {"DATA_QUALITY", "SLA_REJECT_RATIO"} <= alert_types(res)
    assert res.sla_breached is True
    rules = {(i.symbol, i.rule) for i in res.issues}
    assert ("KOSDAQ", "MISSING_TICK") in rules
    assert ("EURKRW", "NULL_PRICE") in rules
    run = storage.get_run(res.run_id)
    assert run["status"] == "PARTIAL"
    assert run["records_valid"] == 6
    assert run["records_rejected"] == 2
    assert run["sla_breached"] == 1


def test_delay_breaches_duration_sla_but_keeps_data(pipeline, storage):
    res = pipeline.run_cycle(scenario="delay")
    assert res.status == "SUCCESS"
    assert res.records_valid == 8
    assert res.duration_ms >= 4200
    assert res.sla_breached is True
    assert "SLA_DURATION" in alert_types(res)
    run = storage.get_run(res.run_id)
    assert run["sla_breached"] == 1
    sla_alert = [a for a in storage.list_alerts(run_id=res.run_id) if a["alert_type"] == "SLA_DURATION"][0]
    assert sla_alert["details"]["duration_ms"] == res.duration_ms
    assert sla_alert["details"]["max_duration_ms"] == 3000


def test_chaos_scenario_rotates_through_failure_modes(pipeline, storage, clock):
    results = []
    for i in range(6):
        results.append(pipeline.run_cycle(scenario="chaos", cycle=i))
        clock.advance(seconds=60)  # 스케줄러처럼 사이클 간 시간 경과
    assert [r.status for r in results] == ["SUCCESS", "RECOVERED", "PARTIAL", "PARTIAL", "SUCCESS", "FAILED"]
    assert [r.effective_scenario for r in results] == [
        "normal",
        "transient",
        "anomaly",
        "missing",
        "delay",
        "permanent",
    ]
    assert results[1].attempts == 3
    assert "SLA_REJECT_RATIO" in alert_types(results[3])
    assert results[4].sla_breached is True
    assert "PERMANENT_FAILURE" in alert_types(results[5])

    kpis = storage.kpis("market-data-eod")
    assert kpis["total_runs"] == 6
    assert kpis["status_counts"] == {"SUCCESS": 2, "RECOVERED": 1, "PARTIAL": 2, "FAILED": 1}
    assert kpis["dlq_pending"] == 1
    assert kpis["sla_breached_runs"] == 2
    assert kpis["anomalies_detected"] >= 1
    stored_runs = storage.list_runs(limit=10)
    assert [r["cycle"] for r in stored_runs] == [5, 4, 3, 2, 1, 0]
    assert stored_runs[-1]["scenario"] == "chaos:normal"
    assert stored_runs[0]["scenario"] == "chaos:permanent"


def test_replay_all_processes_every_pending_item(pipeline, storage, clock):
    first = pipeline.run_cycle(scenario="permanent")
    clock.advance(seconds=1)
    second = pipeline.run_cycle(scenario="permanent")
    assert first.dlq_id != second.dlq_id
    assert len(storage.list_dlq(status="PENDING")) == 2

    clock.advance(seconds=10)
    outcomes = pipeline.replay_dlq(replay_all=True)
    assert len(outcomes) == 2
    assert all(o.ok for o in outcomes)
    assert storage.list_dlq(status="PENDING") == []
    assert len(storage.list_dlq(status="REPLAYED")) == 2
    runs = storage.list_runs(limit=10)
    replay_runs = [r for r in runs if r["trigger_type"] == "dlq_replay"]
    assert len(replay_runs) == 2
    assert all(r["status"] == "SUCCESS" for r in replay_runs)


def test_replay_failure_keeps_dlq_pending(pipeline, storage, clock):
    res = pipeline.run_cycle(scenario="permanent")
    item = storage.get_dlq(res.dlq_id)
    broken_payload = dict(item["payload"])
    broken_payload["source"] = "ftp"  # 지원하지 않는 소스 → 재처리 실패 유도
    storage._execute("UPDATE dlq_message SET payload = ? WHERE id = ?", (json.dumps(broken_payload), res.dlq_id))

    clock.advance(seconds=5)
    outcome = pipeline.replay_dlq(dlq_id=res.dlq_id)[0]
    assert outcome.ok is False
    assert outcome.status == "PENDING"
    kept = storage.get_dlq(res.dlq_id)
    assert kept["status"] == "PENDING"
    assert "ftp" in kept["last_error"]
    assert kept["replay_run_id"] is None


def test_policy_override_controls_sla(pipeline, storage):
    storage.upsert_policy(replace(storage.get_policy("market-data-eod"), max_duration_ms=50))
    res = pipeline.run_cycle(scenario="normal")
    assert res.duration_ms > 50  # normal 시뮬레이션 지연 ~110ms
    assert res.sla_breached is True
    assert "SLA_DURATION" in alert_types(res)
    assert storage.get_run(res.run_id)["sla_breached"] == 1


def test_check_sla_after_clock_jump_flags_data_lag(pipeline, clock, storage):
    res = pipeline.run_cycle(scenario="normal")
    finish = clock() + timedelta(milliseconds=res.duration_ms)
    clock.advance(seconds=301 + res.duration_ms / 1000)
    report = check_sla(storage, "market-data-eod", now=clock())
    assert report.breached is True
    assert [f.alert_type for f in report.findings] == ["SLA_DATA_LAG"]
    assert len(report.created_alerts) == 1
    assert report.created_alerts[0]["details"]["lag_s"] >= 301
    assert finish <= clock()


def test_run_cycle_auto_increments_cycle(pipeline):
    cycles = [pipeline.run_cycle(scenario="normal").cycle for _ in range(3)]
    assert cycles == [0, 1, 2]
    # 명시적 cycle 지정 후에는 그 다음 번호로 이어진다
    assert pipeline.run_cycle(scenario="normal", cycle=9).cycle == 9
    assert pipeline.run_cycle(scenario="normal").cycle == 10


def test_invalid_scenario_raises(pipeline):
    import pytest

    with pytest.raises(ValueError):
        pipeline.run_cycle(scenario="nope")


def test_result_to_dict_is_serializable(pipeline):
    for _ in range(5):
        pipeline.run_cycle(scenario="normal")
    res = pipeline.run_cycle(scenario="anomaly")
    payload = res.to_dict()
    assert payload["status"] == "PARTIAL"
    assert payload["alerts"][0]["alert_type"] == "ANOMALY"
    assert any(i["rule"] == "ZSCORE_OUTLIER" for i in payload["issues"])
    assert json.loads(json.dumps(payload, ensure_ascii=False))["run_id"] == res.run_id
    assert iso(pipeline.clock()).endswith("Z")
