from datetime import UTC, datetime

import pytest

from finops_monitor.collector import (
    SYMBOL_SPECS,
    NonRetryableCollectionError,
    SimulatedFeed,
    TransientCollectionError,
    build_feed,
    parse_frankfurter_rates,
    resolve_scenario,
)

NOW = datetime(2026, 12, 20, 6, 0, 0, tzinfo=UTC)


def test_normal_feed_returns_all_expected_symbols_with_positive_prices():
    feed = SimulatedFeed(scenario="normal", seed=42, cycle=0)
    ticks = feed.fetch(NOW)
    assert [t.symbol for t in ticks] == feed.expected_symbols()
    assert len(ticks) == len(SYMBOL_SPECS) == 8
    assert all(t.price is not None and t.price > 0 for t in ticks)
    assert all(t.observed_at == NOW and t.collected_at == NOW for t in ticks)
    assert all(t.source == "sim" for t in ticks)
    assert feed.attempt_latencies_ms and 10 <= feed.attempt_latencies_ms[0] < 200


def test_same_seed_and_cycle_is_deterministic():
    a = SimulatedFeed(scenario="normal", seed=42, cycle=3).fetch(NOW)
    b = SimulatedFeed(scenario="normal", seed=42, cycle=3).fetch(NOW)
    assert [(t.symbol, t.price, t.volume) for t in a] == [(t.symbol, t.price, t.volume) for t in b]
    c = SimulatedFeed(scenario="normal", seed=42, cycle=4).fetch(NOW)
    assert [t.price for t in a] != [t.price for t in c]


def test_feed_continues_from_last_prices():
    feed = SimulatedFeed(scenario="normal", seed=7, cycle=1, last_prices={"USDKRW": 2000.0})
    ticks = {t.symbol: t for t in feed.fetch(NOW)}
    usd = ticks["USDKRW"].price
    assert usd is not None
    assert abs(usd - 2000.0) / 2000.0 < 0.02
    assert feed.last_prices["USDKRW"] == usd


def test_transient_scenario_fails_twice_then_recovers():
    feed = SimulatedFeed(scenario="transient", seed=7, cycle=0)
    for _ in range(2):
        with pytest.raises(TransientCollectionError):
            feed.fetch(NOW)
    ticks = feed.fetch(NOW)
    assert len(ticks) == 8
    assert feed.attempt_latencies_ms[:2] == [500, 500]
    assert 480 <= feed.attempt_latencies_ms[2] <= 530


def test_permanent_scenario_always_fails():
    feed = SimulatedFeed(scenario="permanent", seed=7, cycle=0)
    for _ in range(4):
        with pytest.raises(TransientCollectionError):
            feed.fetch(NOW)
    assert feed.attempt_latencies_ms == [600, 600, 600, 600]
    assert "503" in (feed.last_error or "")


def test_anomaly_scenario_injects_spike_without_moving_baseline():
    normal = {t.symbol: t for t in SimulatedFeed(scenario="normal", seed=42, cycle=2).fetch(NOW)}
    feed = SimulatedFeed(scenario="anomaly", seed=42, cycle=2)
    anomalous = {t.symbol: t for t in feed.fetch(NOW)}
    usd_anom = anomalous["USDKRW"].price
    usd_norm = normal["USDKRW"].price
    assert usd_anom is not None and usd_norm is not None
    assert usd_anom == pytest.approx(round(usd_norm * 1.18, 2))
    assert usd_anom / usd_norm - 1 == pytest.approx(0.18, abs=0.001)
    # 기준가(last_prices)는 정상 가격을 유지한다
    assert feed.last_prices["USDKRW"] == pytest.approx(usd_norm)
    # 나머지 심볼은 정상 피드와 동일
    for code in ("KOSPI200", "KOSDAQ", "EURKRW", "005930"):
        assert anomalous[code].price == normal[code].price


def test_missing_scenario_drops_symbol_and_nulls_price():
    feed = SimulatedFeed(scenario="missing", seed=7, cycle=0)
    ticks = {t.symbol: t for t in feed.fetch(NOW)}
    assert "KOSDAQ" not in ticks
    assert ticks["EURKRW"].price is None
    assert len(ticks) == 7


def test_delay_scenario_has_sla_breaching_latency():
    feed = SimulatedFeed(scenario="delay", seed=7, cycle=0)
    ticks = feed.fetch(NOW)
    assert len(ticks) == 8
    assert feed.attempt_latencies_ms == [4200]


def test_chaos_rotation_covers_all_scenarios():
    seq = [resolve_scenario("chaos", i) for i in range(6)]
    assert seq == ["normal", "transient", "anomaly", "missing", "delay", "permanent"]
    assert resolve_scenario("chaos", 6) == "normal"
    assert resolve_scenario("normal", 5) == "normal"


def test_unknown_scenario_and_source_raise():
    with pytest.raises(ValueError):
        SimulatedFeed(scenario="unknown")
    with pytest.raises(ValueError):
        build_feed("ftp")


def test_build_feed_live_and_sim():
    assert isinstance(build_feed("sim"), SimulatedFeed)
    live = build_feed("live")
    assert live.source_name == "live"
    assert live.expected_symbols() == ["USDKRW", "EURKRW", "JPY100KRW"]


def test_parse_frankfurter_rates():
    payload = {"base": "USD", "rates": {"KRW": 1462.30, "EUR": 0.92, "JPY": 157.0}}
    ticks = {t.symbol: t for t in parse_frankfurter_rates(payload, NOW)}
    assert ticks["USDKRW"].price == pytest.approx(1462.30)
    assert ticks["EURKRW"].price == pytest.approx(round(1462.30 / 0.92, 2))
    assert ticks["JPY100KRW"].price == pytest.approx(round(1462.30 / 157.0 * 100, 2))
    assert all(t.source == "live" and t.observed_at == NOW for t in ticks.values())


def test_parse_frankfurter_rates_rejects_bad_payload():
    with pytest.raises(NonRetryableCollectionError):
        parse_frankfurter_rates({"rates": {"KRW": 1462.3}}, NOW)
    with pytest.raises(NonRetryableCollectionError):
        parse_frankfurter_rates({"rates": {"KRW": 0, "EUR": 0.9, "JPY": 150}}, NOW)
    with pytest.raises(NonRetryableCollectionError):
        parse_frankfurter_rates(None, NOW)  # type: ignore[arg-type]
