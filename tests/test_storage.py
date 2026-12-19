from pathlib import Path

from finops_monitor.config import SlaPolicy
from finops_monitor.storage import Storage

ROOT = Path(__file__).resolve().parents[1]


def insert_run(storage: Storage, run_id: str, **overrides):
    params = dict(
        run_id=run_id,
        job_name="market-data-eod",
        source_mode="sim",
        scenario="normal",
        cycle=0,
        trigger_type="cli",
        started_at="2026-12-20T06:00:00.000Z",
        finished_at="2026-12-20T06:00:01.000Z",
        duration_ms=120,
        attempt_count=1,
        records_expected=8,
        records_fetched=8,
        records_valid=8,
        records_rejected=0,
        status="SUCCESS",
    )
    params.update(overrides)
    storage.insert_run(**params)


def insert_tick(storage: Storage, run_id: str, symbol: str, price, status="VALID", observed_at="2026-12-20T06:00:00.000Z"):
    storage.insert_ticks(
        [
            {
                "run_id": run_id,
                "symbol": symbol,
                "name": symbol,
                "asset_class": "fx",
                "currency": "KRW",
                "price": price,
                "volume": 100,
                "change_rate": 0.001,
                "zscore": 0.5,
                "observed_at": observed_at,
                "collected_at": observed_at,
                "source": "sim",
                "status": status,
            }
        ]
    )


def test_schema_creates_expected_tables(storage):
    rows = storage._query("SELECT name FROM sqlite_master WHERE type = 'table'")
    tables = {r["name"] for r in rows}
    assert {"batch_run", "market_tick", "validation_issue", "dlq_message", "alert", "sla_policy"} <= tables
    indexes = {r["name"] for r in storage._query("SELECT name FROM sqlite_master WHERE type = 'index'")}
    assert {"idx_tick_symbol_observed", "idx_tick_run", "idx_tick_status_symbol", "idx_batch_run_job_finished", "uq_alert_run_type"} <= indexes


def test_mysql_schema_defines_same_tables_and_indexes():
    sql = (ROOT / "sql" / "schema.sql").read_text(encoding="utf-8")
    for table in ("batch_run", "market_tick", "validation_issue", "dlq_message", "alert", "sla_policy"):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql
    for index in (
        "idx_tick_symbol_observed",
        "idx_tick_run",
        "idx_tick_status_symbol",
        "idx_batch_run_job_finished",
        "idx_dlq_status_created",
        "uq_alert_run_type",
        "idx_alert_ack",
    ):
        assert index in sql
    assert "utf8mb4" in sql and "DATETIME(3)" in sql


def test_policy_seed_and_upsert(storage):
    assert storage.get_policy("market-data-eod") is None
    seeded = storage.seed_default_policy("market-data-eod")
    assert seeded.max_duration_ms == 3000
    assert seeded.max_data_lag_s == 300
    assert seeded.max_rejected_ratio == 0.2
    assert seeded.updated_at is not None
    assert storage.get_policy("market-data-eod").max_duration_ms == 3000

    updated = SlaPolicy(job_name="market-data-eod", max_duration_ms=1500, max_data_lag_s=60, max_rejected_ratio=0.1)
    storage.upsert_policy(updated)
    got = storage.get_policy("market-data-eod")
    assert got.max_duration_ms == 1500
    assert got.max_data_lag_s == 60
    assert got.max_rejected_ratio == 0.1


def test_run_insert_list_latest_and_next_cycle(storage):
    assert storage.count_runs("market-data-eod") == 0
    assert storage.next_cycle("market-data-eod") == 0
    insert_run(storage, "run-a", cycle=0, finished_at="2026-12-20T06:00:01.000Z")
    insert_run(storage, "run-b", cycle=2, finished_at="2026-12-20T06:05:01.000Z", status="FAILED")
    assert storage.count_runs("market-data-eod") == 2
    assert storage.next_cycle("market-data-eod") == 3
    assert storage.get_run("run-a")["status"] == "SUCCESS"
    assert storage.get_run("nope") is None
    assert storage.latest_run("market-data-eod")["run_id"] == "run-b"
    runs = storage.list_runs(limit=10, job_name="market-data-eod")
    assert [r["run_id"] for r in runs] == ["run-b", "run-a"]


def test_run_sla_update(storage):
    insert_run(storage, "run-a")
    storage.update_run_sla("run-a", True)
    assert storage.get_run("run-a")["sla_breached"] == 1


def test_price_history_excludes_rejected_and_orders_ascending(storage):
    insert_run(storage, "run-a")
    insert_tick(storage, "run-a", "USDKRW", 1460.0, observed_at="2026-12-20T06:00:00.000Z")
    insert_tick(storage, "run-a", "USDKRW", 1461.0, observed_at="2026-12-20T06:01:00.000Z")
    insert_tick(storage, "run-a", "USDKRW", 5000.0, status="REJECTED", observed_at="2026-12-20T06:02:00.000Z")
    insert_tick(storage, "run-a", "USDKRW", 1462.0, observed_at="2026-12-20T06:03:00.000Z")
    assert storage.price_history("USDKRW", limit=10) == [1460.0, 1461.0, 1462.0]
    assert storage.price_history("USDKRW", limit=2) == [1461.0, 1462.0]
    assert storage.latest_valid_prices() == {"USDKRW": 1462.0}
    assert storage.latest_valid_observed_at("market-data-eod") == "2026-12-20T06:03:00.000Z"
    assert storage.latest_valid_observed_at("other-job") is None


def test_tick_series_and_symbol_meta_include_rejected(storage):
    insert_run(storage, "run-a")
    insert_tick(storage, "run-a", "USDKRW", 1460.0, observed_at="2026-12-20T06:00:00.000Z")
    insert_tick(storage, "run-a", "USDKRW", 1700.0, status="REJECTED", observed_at="2026-12-20T06:01:00.000Z")
    insert_tick(storage, "run-a", "KOSDAQ", 718.4, observed_at="2026-12-20T06:00:00.000Z")
    series = storage.tick_series(limit_per_symbol=10)
    assert set(series) == {"USDKRW", "KOSDAQ"}
    assert [p["st"] for p in series["USDKRW"]] == ["VALID", "REJECTED"]
    assert [p["p"] for p in series["USDKRW"]] == [1460.0, 1700.0]
    meta = storage.symbol_meta()
    assert [m["symbol"] for m in meta] == ["KOSDAQ", "USDKRW"]


def test_alert_dedupe_acknowledge(storage):
    first = storage.add_alert(
        run_id="run-a", alert_type="ANOMALY", severity="WARNING", message="m1", details={"symbols": ["USDKRW"]},
        created_at="2026-12-20T06:00:00.000Z",
    )
    assert first is not None
    assert first["details"] == {"symbols": ["USDKRW"]}
    assert first["acknowledged"] == 0
    dup = storage.add_alert(
        run_id="run-a", alert_type="ANOMALY", severity="WARNING", message="m2",
        created_at="2026-12-20T06:00:01.000Z",
    )
    assert dup is None
    other = storage.add_alert(
        run_id="run-a", alert_type="SLA_DURATION", severity="WARNING", message="m3",
        created_at="2026-12-20T06:00:02.000Z",
    )
    assert other is not None
    null_run = storage.add_alert(
        run_id=None, alert_type="SLA_DATA_LAG", severity="CRITICAL", message="m4",
        created_at="2026-12-20T06:00:03.000Z",
    )
    assert null_run is not None
    assert storage.add_alert(run_id=None, alert_type="SLA_DATA_LAG", severity="CRITICAL", message="dup") is None

    assert [a["alert_type"] for a in storage.list_alerts(unacknowledged_only=True)] == [
        "SLA_DATA_LAG",
        "SLA_DURATION",
        "ANOMALY",
    ]
    assert storage.ack_alert(first["id"]) is True
    assert storage.ack_alert(99999) is False
    assert len(storage.list_alerts(unacknowledged_only=True)) == 2
    assert storage.ack_all_alerts() == 2
    assert storage.list_alerts(unacknowledged_only=True) == []
    assert [a["id"] for a in storage.list_alerts(run_id="run-a")] == [other["id"], first["id"]]


def test_kpis_aggregation(storage):
    insert_run(storage, "run-a", cycle=0, records_valid=8, records_rejected=0, duration_ms=100, status="SUCCESS")
    insert_run(storage, "run-b", cycle=1, records_valid=7, records_rejected=1, duration_ms=300, status="PARTIAL", sla_breached=True)
    insert_run(storage, "run-c", cycle=2, records_valid=8, records_rejected=0, duration_ms=200, status="RECOVERED")
    insert_run(storage, "run-d", cycle=3, records_valid=0, records_rejected=8, duration_ms=400, status="FAILED")
    storage.insert_issue(run_id="run-b", symbol="USDKRW", rule="CHANGE_RATE_OUTLIER", severity="ERROR", message="x", value=0.2, created_at="2026-12-20T06:00:00.000Z")
    storage.insert_issue(run_id="run-b", symbol="USDKRW", rule="ZSCORE_OUTLIER", severity="ERROR", message="y", value=9.0, created_at="2026-12-20T06:00:00.000Z")
    storage.enqueue_dlq(run_id="run-d", job_name="market-data-eod", symbol=None, payload={}, error="e", attempts=4, created_at="2026-12-20T06:00:00.000Z")
    storage.add_alert(run_id="run-b", alert_type="ANOMALY", severity="WARNING", message="a", created_at="2026-12-20T06:00:00.000Z")
    storage.add_alert(run_id="run-d", alert_type="PERMANENT_FAILURE", severity="CRITICAL", message="b", created_at="2026-12-20T06:00:00.000Z")

    k = storage.kpis("market-data-eod")
    assert k["total_runs"] == 4
    assert k["status_counts"] == {"SUCCESS": 1, "RECOVERED": 1, "PARTIAL": 1, "FAILED": 1}
    assert k["success_runs"] == 2
    assert k["success_rate"] == 0.5
    assert k["avg_duration_ms"] == 250
    assert k["max_duration_ms"] == 400
    assert k["sla_breached_runs"] == 1
    assert k["valid_records"] == 23
    assert k["rejected_records"] == 9
    assert k["dlq_pending"] == 1
    assert k["dlq_replayed"] == 0
    assert k["alerts_total"] == 2
    assert k["alerts_unacknowledged"] == 2
    assert k["anomalies_detected"] == 2
