import random
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from finops_monitor.config import AppConfig, RetryConfig, ValidationConfig  # noqa: E402
from finops_monitor.pipeline import MarketBatchPipeline  # noqa: E402
from finops_monitor.storage import Storage  # noqa: E402

FIXED_NOW = datetime(2026, 12, 20, 6, 0, 0, tzinfo=UTC)


class FrozenClock:
    """테스트용 고정/전진 시계."""

    def __init__(self, start: datetime = FIXED_NOW) -> None:
        self._now = start

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float = 0, milliseconds: float = 0) -> datetime:
        self._now += timedelta(seconds=seconds, milliseconds=milliseconds)
        return self._now


@pytest.fixture
def clock() -> FrozenClock:
    return FrozenClock()


@pytest.fixture
def storage(tmp_path):
    st = Storage(f"sqlite:///{tmp_path / 'test.db'}")
    st.init_schema()
    yield st
    st.close()


@pytest.fixture
def fast_config(tmp_path) -> AppConfig:
    return AppConfig(
        db_url=f"sqlite:///{tmp_path / 'pipeline.db'}",
        job_name="market-data-eod",
        source="sim",
        seed=42,
        retry=RetryConfig(max_attempts=4, base_delay_s=0.001, max_delay_s=0.01, multiplier=2.0),
        validation=ValidationConfig(
            zscore_threshold=5.0,
            zscore_window=20,
            min_history=5,
            change_rate_threshold=0.05,
            stale_after_s=120.0,
        ),
    )


@pytest.fixture
def no_sleep():
    calls: list[float] = []

    def _sleep(seconds: float) -> None:
        calls.append(seconds)

    _sleep.calls = calls  # type: ignore[attr-defined]
    return _sleep


@pytest.fixture
def pipeline(storage, fast_config, clock, no_sleep):
    return MarketBatchPipeline(
        storage,
        fast_config,
        clock=clock,
        sleep_fn=no_sleep,
        rng=random.Random(1234),
    )
