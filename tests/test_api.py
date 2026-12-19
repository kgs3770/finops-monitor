import json
import threading
import urllib.error
import urllib.request

import pytest

from finops_monitor.config import AppConfig, RetryConfig, ValidationConfig
from finops_monitor.pipeline import MarketBatchPipeline
from finops_monitor.server import create_server
from finops_monitor.storage import Storage


def http_request(method: str, url: str, body=None):
    data = None
    headers = {}
    if body is not None:
        raw = body if isinstance(body, str) else json.dumps(body)
        data = raw.encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.headers.get("Content-Type", ""), resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers.get("Content-Type", ""), exc.read().decode("utf-8")


def get_json(url: str):
    status, ctype, text = http_request("GET", url)
    assert "application/json" in ctype
    return status, json.loads(text)


def post_json(url: str, body):
    status, ctype, text = http_request("POST", url, body)
    assert "application/json" in ctype
    return status, json.loads(text)


@pytest.fixture
def api(tmp_path):
    db_url = f"sqlite:///{tmp_path / 'api.db'}"
    cfg = AppConfig(
        db_url=db_url,
        job_name="market-data-eod",
        source="sim",
        seed=42,
        retry=RetryConfig(max_attempts=3, base_delay_s=0.001, max_delay_s=0.002, multiplier=2.0),
        validation=ValidationConfig(zscore_threshold=5.0, zscore_window=20, min_history=5, change_rate_threshold=0.05),
    )
    with Storage(db_url) as st:
        pipeline = MarketBatchPipeline(st, cfg, sleep_fn=lambda seconds: None)
        for cycle in range(6):
            pipeline.run_cycle(scenario="chaos", cycle=cycle)
    httpd = create_server(db_url, "127.0.0.1", 0, job_name="market-data-eod", verbose=False)
    port = httpd.server_address[1]
    thread = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}", db_url
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


def test_dashboard_html(api):
    base, _ = api
    status, ctype, text = http_request("GET", base + "/")
    assert status == 200
    assert "text/html" in ctype
    assert "finops-monitor" in text
    assert "금융 데이터 배치 파이프라인 운영 관제" in text
    assert "/api/summary" in text
    assert "DLQ" in text


def test_health_reports_degraded_while_dlq_pending(api):
    base, _ = api
    status, data = get_json(base + "/health")
    assert status == 200
    assert data["db"] == "ok"
    assert data["job_name"] == "market-data-eod"
    assert data["dlq_pending"] == 1
    assert data["status"] == "degraded"
    assert data["latest_run"]["status"] == "FAILED"
    assert data["alerts_unacknowledged"] >= 5


def test_metrics_prometheus_exposition(api):
    base, _ = api
    status, ctype, text = http_request("GET", base + "/metrics")
    assert status == 200
    assert "text/plain" in ctype
    job = 'job="market-data-eod"'
    assert "# TYPE finops_batch_runs_total counter" in text
    assert f'finops_batch_runs_total{{{job},status="SUCCESS"}} 2' in text
    assert f'finops_batch_runs_total{{{job},status="RECOVERED"}} 1' in text
    assert f'finops_batch_runs_total{{{job},status="PARTIAL"}} 2' in text
    assert f'finops_batch_runs_total{{{job},status="FAILED"}} 1' in text
    assert f"finops_dlq_pending{{{job}}} 1" in text
    assert f"finops_records_valid_total{{{job}}} 37" in text  # 8+8+7+6+8+0
    assert f"finops_records_rejected_total{{{job}}} 11" in text  # 0+0+1+2+0+8
    assert f"finops_sla_breached_runs_total{{{job}}} 2" in text
    assert f"finops_last_run_duration_ms{{{job}}}" in text
    assert f"finops_sla_policy_max_duration_ms{{{job}}} 3000" in text


def test_runs_list_and_detail(api):
    base, _ = api
    status, data = get_json(base + "/api/runs?limit=3")
    assert status == 200
    assert data["count"] == 3
    assert len(data["runs"]) == 3
    assert data["runs"][0]["cycle"] == 5  # 마지막 실행이 첫 번째

    status, all_runs = get_json(base + "/api/runs?limit=20")
    assert all_runs["count"] == 6
    partial = [r for r in all_runs["runs"] if r["status"] == "PARTIAL"]
    assert len(partial) == 2

    # 이상치로 격리된 실행 상세: 이슈와 알림이 함께 반환된다
    anomaly_run = next(r for r in partial if "anomaly" in r["scenario"])
    status, detail = get_json(base + f"/api/runs/{anomaly_run['run_id']}")
    assert status == 200
    assert detail["run"]["run_id"] == anomaly_run["run_id"]
    rules = {i["rule"] for i in detail["issues"]}
    assert "CHANGE_RATE_OUTLIER" in rules
    assert any(a["alert_type"] == "ANOMALY" for a in detail["alerts"])


def test_dlq_endpoints_and_replay_flow(api):
    base, _ = api
    status, pending = get_json(base + "/api/dlq")
    assert status == 200
    assert pending["count"] == 1
    item = pending["items"][0]
    assert item["status"] == "PENDING"
    assert item["attempts"] == 3  # fast config max_attempts
    assert item["payload"]["job_name"] == "market-data-eod"
    assert "503" in item["error"]
    dlq_id = item["id"]

    status, replay = post_json(base + "/api/dlq/replay", {"id": dlq_id})
    assert status == 200
    assert replay["count"] == 1
    outcome = replay["outcomes"][0]
    assert outcome["ok"] is True
    assert outcome["status"] == "REPLAYED"
    assert outcome["new_run_id"]

    status, pending_after = get_json(base + "/api/dlq")
    assert pending_after["count"] == 0

    status, all_items = get_json(base + "/api/dlq?status=all")
    replayed = [i for i in all_items["items"] if i["id"] == dlq_id][0]
    assert replayed["status"] == "REPLAYED"
    assert replayed["replay_run_id"] == outcome["new_run_id"]
    assert replayed["replayed_at"]

    status, detail = get_json(base + f"/api/runs/{outcome['new_run_id']}")
    assert detail["run"]["status"] == "SUCCESS"
    assert detail["run"]["trigger_type"] == "dlq_replay"
    assert detail["run"]["records_valid"] == 8

    status, health = get_json(base + "/health")
    assert health["dlq_pending"] == 0
    assert health["status"] == "ok"
    assert health["latest_run"]["status"] == "SUCCESS"

    # 남은 PENDING이 없을 때 전체 재처리 호출은 빈 결과를 반환한다
    status, replay_all = post_json(base + "/api/dlq/replay", {"all": True})
    assert status == 200
    assert replay_all["count"] == 0


def test_alerts_endpoint_and_ack(api):
    base, _ = api
    status, data = get_json(base + "/api/alerts?limit=50")
    assert status == 200
    types = {a["alert_type"] for a in data["alerts"]}
    assert {"PERMANENT_FAILURE", "ANOMALY", "DATA_QUALITY", "SLA_DURATION", "SLA_REJECT_RATIO"} <= types
    assert all(a["acknowledged"] == 0 for a in data["alerts"])
    total_unack = data["count"]
    assert total_unack >= 5

    first_id = data["alerts"][0]["id"]
    status, ack = post_json(base + "/api/alerts/ack", {"id": first_id})
    assert status == 200
    assert ack == {"acknowledged": 1, "id": first_id}

    status, unack = get_json(base + "/api/alerts?unack=1&limit=50")
    assert unack["count"] == total_unack - 1

    status, ack_all = post_json(base + "/api/alerts/ack", {"all": True})
    assert status == 200
    assert ack_all["acknowledged"] == total_unack - 1
    status, unack_after = get_json(base + "/api/alerts?unack=1")
    assert unack_after["count"] == 0


def test_summary_payload_structure(api):
    base, _ = api
    status, data = get_json(base + "/api/summary")
    assert status == 200
    assert data["job_name"] == "market-data-eod"
    assert data["policy"]["max_duration_ms"] == 3000
    assert data["policy"]["max_data_lag_s"] == 300
    k = data["kpis"]
    assert k["total_runs"] == 6
    assert k["status_counts"] == {"SUCCESS": 2, "RECOVERED": 1, "PARTIAL": 2, "FAILED": 1}
    assert k["dlq_pending"] == 1
    assert k["sla_breached_runs"] == 2
    assert k["anomalies_detected"] >= 1
    assert len(data["symbols"]) == 8
    assert set(data["series"]) == {"KOSPI200", "KOSDAQ", "USDKRW", "EURKRW", "JPY100KRW", "KTB3Y", "US10Y", "005930"}
    usd = data["series"]["USDKRW"]
    assert len(usd) >= 5
    assert any(p["st"] == "REJECTED" for p in usd)
    assert {"t", "p", "st", "z", "chg"} <= set(usd[0])
    assert len(data["recent_runs"]) == 6
    assert data["recent_runs"][0]["cycle"] == 5
    assert len(data["dlq"]) == 1
    assert len(data["alerts"]) >= 5
    assert data["last_valid_observed_at"] is not None
    assert data["latest_run"]["cycle"] == 5


def test_error_responses(api):
    base, _ = api
    status, ctype, text = http_request("GET", base + "/api/unknown")
    assert status == 404
    assert json.loads(text)["status"] == 404

    status, _, _ = http_request("GET", base + "/api/runs/no-such-run")
    assert status == 404

    status, _, text = http_request("POST", base + "/api/dlq/replay", "{not-json")
    assert status == 400
    assert "error" in json.loads(text)

    status, _, text = http_request("POST", base + "/api/dlq/replay", {})
    assert status == 400

    status, _, _ = http_request("POST", base + "/api/dlq/replay", {"id": 999999})
    assert status == 400

    status, _, _ = http_request("POST", base + "/api/alerts/ack", {"id": 999999})
    assert status == 404

    status, _, _ = http_request("GET", base + "/api/dlq/replay")
    assert status == 404
