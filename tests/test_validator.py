from datetime import UTC, datetime, timedelta

from finops_monitor.collector import MarketTick
from finops_monitor.config import ValidationConfig
from finops_monitor.validator import validate_batch, validate_tick

NOW = datetime(2026, 12, 20, 6, 0, 0, tzinfo=UTC)
CFG = ValidationConfig(
    zscore_threshold=5.0,
    zscore_window=20,
    min_history=5,
    change_rate_threshold=0.05,
    stale_after_s=120.0,
)


def make_tick(
    symbol: str = "USDKRW",
    price: float | None = 1462.30,
    volume: int | None = 450_000,
    observed_at: datetime = NOW,
) -> MarketTick:
    return MarketTick(
        symbol=symbol,
        name="원/달러 환율",
        asset_class="fx",
        currency="KRW",
        price=price,
        volume=volume,
        observed_at=observed_at,
        collected_at=observed_at,
        source="sim",
    )


def rules_of(issues):
    return [i.rule for i in issues]


def test_valid_tick_is_accepted_without_issues():
    ev = validate_tick(make_tick(), [1458.0, 1460.0, 1461.0, 1459.0, 1462.0, 1461.5], CFG, NOW)
    assert ev.accepted is True
    assert ev.issues == []
    assert ev.change_rate is not None
    assert ev.zscore is not None
    assert abs(ev.change_rate) < 0.05


def test_null_price_is_rejected():
    ev = validate_tick(make_tick(price=None), [1460.0], CFG, NOW)
    assert ev.accepted is False
    assert "NULL_PRICE" in rules_of(ev.issues)
    assert ev.change_rate is None
    assert ev.zscore is None


def test_zero_and_negative_price_are_rejected():
    for bad in (0, 0.0, -5.0):
        ev = validate_tick(make_tick(price=bad), [], CFG, NOW)
        assert ev.accepted is False
        assert "NON_POSITIVE_PRICE" in rules_of(ev.issues)


def test_negative_volume_is_error_and_null_volume_is_warning():
    ev_neg = validate_tick(make_tick(volume=-1), [], CFG, NOW)
    assert ev_neg.accepted is False
    assert "NEGATIVE_VOLUME" in rules_of(ev_neg.issues)

    ev_null = validate_tick(make_tick(volume=None), [], CFG, NOW)
    assert ev_null.accepted is True
    assert rules_of(ev_null.issues) == ["NULL_VOLUME"]
    assert ev_null.issues[0].severity == "WARNING"


def test_stale_tick_is_rejected():
    old = NOW - timedelta(seconds=300)
    ev = validate_tick(make_tick(observed_at=old), [], CFG, NOW)
    assert ev.accepted is False
    assert "STALE_DATA" in rules_of(ev.issues)


def test_change_rate_outlier_is_detected():
    # 직전 1460 → 1540 (+5.5%)
    ev = validate_tick(make_tick(price=1540.0), [1460.0], CFG, NOW)
    assert ev.accepted is False
    assert "CHANGE_RATE_OUTLIER" in rules_of(ev.issues)
    assert ev.change_rate is not None
    assert ev.change_rate > 0.05


def test_zscore_outlier_is_detected_with_full_history():
    history = [100.0, 101.0, 99.0, 100.5, 99.5, 100.0]
    ev = validate_tick(make_tick(price=120.0), history, CFG, NOW)
    assert ev.accepted is False
    assert "ZSCORE_OUTLIER" in rules_of(ev.issues)
    assert ev.zscore is not None
    assert ev.zscore > 5.0


def test_zscore_is_skipped_when_history_is_short():
    ev = validate_tick(make_tick(price=100.8), [100.0, 100.0], CFG, NOW)
    assert ev.zscore is None
    assert "ZSCORE_OUTLIER" not in rules_of(ev.issues)


def test_validate_batch_flags_missing_symbols():
    ticks = [make_tick("USDKRW"), make_tick("EURKRW", price=1580.0)]
    result = validate_batch(
        ticks,
        ["USDKRW", "EURKRW", "KOSDAQ"],
        {"USDKRW": [1460.0], "EURKRW": [1580.0]},
        CFG,
        NOW,
    )
    assert result.expected_count == 3
    assert result.valid_count == 2
    assert result.rejected_count == 0
    assert result.excluded_count == 1
    assert [i.rule for i in result.missing_issues] == ["MISSING_TICK"]
    assert result.missing_issues[0].symbol == "KOSDAQ"


def test_validate_batch_classifies_anomaly_and_quality_issues():
    ticks = [
        make_tick("USDKRW", price=1750.0),  # 급변동
        make_tick("EURKRW", price=None),  # 결측
        make_tick("KTB3Y", price=2.94, volume=0),
    ]
    result = validate_batch(
        ticks,
        ["USDKRW", "EURKRW", "KTB3Y", "KOSDAQ"],
        {"USDKRW": [1460.0], "EURKRW": [1588.0], "KTB3Y": [2.93]},
        CFG,
        NOW,
    )
    assert result.valid_count == 1
    assert result.rejected_count == 2
    assert result.excluded_count == 3
    assert [i.symbol for i in result.anomaly_issues] == ["USDKRW"]
    assert {i.rule for i in result.quality_issues} == {"NULL_PRICE", "MISSING_TICK"}
    assert len(result.error_issues) == 3  # 급변동 1 + 결측 1 + 누락 1 (KTB3Y는 0.34% 변동으로 정상)
    assert len(result.issues) == 3
