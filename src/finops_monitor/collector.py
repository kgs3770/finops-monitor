"""금융 시세 수집기.

- SimulatedFeed: KOSPI/KOSDAQ 지수, 원·달러/유로/엔 환율, 국채 금리, 대표 종목을
  결정적(seed 기반)으로 생성하고 장애 시나리오(지연·결측·급변동·일시/영구 장애)를 주입한다.
- LiveMarketSource: ECB 기준환율 공개 API(Frankfurter)를 이용한 실제 수집 소스(선택 기능).
"""

from __future__ import annotations

import json
import random
import urllib.error
import urllib.request
from dataclasses import dataclass, replace
from datetime import datetime

from .config import iso

SCENARIOS = ("normal", "transient", "permanent", "delay", "missing", "anomaly", "chaos")
_CHAOS_ROTATION = ("normal", "transient", "anomaly", "missing", "delay", "permanent")


class CollectionError(Exception):
    """수집 계층 오류의 기본 클래스."""


class TransientCollectionError(CollectionError):
    """재시도로 복구 가능한 일시 오류(타임아웃, 5xx 등)."""


class NonRetryableCollectionError(CollectionError):
    """재시도해도 무의미한 오류(인증 실패, 스키마 불일치 등)."""


@dataclass(frozen=True)
class SymbolSpec:
    code: str
    name: str
    asset_class: str
    currency: str
    base_price: float
    sigma: float
    decimals: int
    base_volume: int


SYMBOL_SPECS: tuple[SymbolSpec, ...] = (
    SymbolSpec("KOSPI200", "코스피200 지수", "index", "KRW", 412.50, 0.0020, 2, 1_250_000),
    SymbolSpec("KOSDAQ", "코스닥 지수", "index", "KRW", 718.40, 0.0025, 2, 890_000),
    SymbolSpec("USDKRW", "원/달러 환율", "fx", "KRW", 1462.30, 0.0015, 2, 450_000),
    SymbolSpec("EURKRW", "유로/원 환율", "fx", "KRW", 1588.60, 0.0018, 2, 180_000),
    SymbolSpec("JPY100KRW", "엔/원 환율(100엔)", "fx", "KRW", 935.20, 0.0020, 2, 140_000),
    SymbolSpec("KTB3Y", "국고채 3년물 금리", "rate", "%", 2.940, 0.0040, 3, 0),
    SymbolSpec("US10Y", "미국 10년물 국채금리", "rate", "%", 4.180, 0.0045, 3, 0),
    SymbolSpec("005930", "삼성전자", "equity", "KRW", 78_500.0, 0.0060, 0, 8_200_000),
)

# 시뮬레이션 시나리오별 1회 시도 지연(ms)
SIM_LATENCY_MS = {
    "normal": 110,
    "transient": 500,
    "permanent": 600,
    "delay": 4200,
    "missing": 130,
    "anomaly": 120,
}

FRANKFURTER_URL = "https://api.frankfurter.dev/v1/latest?base=USD&symbols=KRW,EUR,JPY"


@dataclass
class MarketTick:
    """수집된 시세 1건."""

    symbol: str
    name: str
    asset_class: str
    currency: str
    price: float | None
    volume: int | None
    observed_at: datetime
    collected_at: datetime
    source: str = "sim"

    def to_payload(self) -> dict:
        return {
            "symbol": self.symbol,
            "name": self.name,
            "asset_class": self.asset_class,
            "currency": self.currency,
            "price": self.price,
            "volume": self.volume,
            "observed_at": iso(self.observed_at),
            "collected_at": iso(self.collected_at),
            "source": self.source,
        }


def resolve_scenario(scenario: str, cycle: int) -> str:
    """chaos 시나리오를 사이클별 단일 시나리오로 회전 배정한다."""
    if scenario not in SCENARIOS:
        raise ValueError(f"지원하지 않는 시나리오입니다: {scenario} (지원: {', '.join(SCENARIOS)})")
    if scenario == "chaos":
        return _CHAOS_ROTATION[cycle % len(_CHAOS_ROTATION)]
    return scenario


class SimulatedFeed:
    """결정적 시세 생성 + 장애 주입 피드."""

    source_name = "sim"

    def __init__(
        self,
        scenario: str = "normal",
        seed: int = 7,
        cycle: int = 0,
        last_prices: dict[str, float] | None = None,
        specs: tuple[SymbolSpec, ...] = SYMBOL_SPECS,
    ) -> None:
        if scenario not in SCENARIOS:
            raise ValueError(f"지원하지 않는 시나리오입니다: {scenario}")
        self.requested_scenario = scenario
        self.scenario = resolve_scenario(scenario, cycle)
        self.seed = seed
        self.cycle = cycle
        self.specs = tuple(specs)
        self._rng = random.Random(seed * 100_003 + cycle * 7_919 + 17)
        self._last_prices: dict[str, float] = {s.code: float(s.base_price) for s in self.specs}
        if last_prices:
            for code, price in last_prices.items():
                if code in self._last_prices and price is not None and price > 0:
                    self._last_prices[code] = float(price)
        self._calls_in_cycle = 0
        self.attempt_latencies_ms: list[int] = []
        self.last_error: str | None = None

    def expected_symbols(self) -> list[str]:
        return [s.code for s in self.specs]

    @property
    def last_prices(self) -> dict[str, float]:
        return dict(self._last_prices)

    def fetch(self, now: datetime) -> list[MarketTick]:
        """한 사이클분 시세를 반환하거나 CollectionError를 던진다."""
        self._calls_in_cycle += 1
        sc = self.scenario
        base_lat = SIM_LATENCY_MS[sc]

        if sc == "transient" and self._calls_in_cycle <= 2:
            self.attempt_latencies_ms.append(base_lat)
            msg = f"upstream timeout after {base_lat}ms (simulated transient failure, attempt {self._calls_in_cycle})"
            self.last_error = msg
            raise TransientCollectionError(msg)

        if sc == "permanent":
            self.attempt_latencies_ms.append(base_lat)
            msg = f"upstream 503 Service Unavailable (simulated permanent outage, attempt {self._calls_in_cycle})"
            self.last_error = msg
            raise TransientCollectionError(msg)

        if sc == "delay":
            latency = base_lat
        else:
            latency = max(10, base_lat + self._rng.randint(-15, 25))
        self.attempt_latencies_ms.append(latency)

        ticks = self._generate(now)
        if sc == "missing":
            ticks = self._inject_missing(ticks)
        elif sc == "anomaly":
            ticks = self._inject_anomaly(ticks)
        return ticks

    def _generate(self, now: datetime) -> list[MarketTick]:
        ticks: list[MarketTick] = []
        for spec in self.specs:
            prev = self._last_prices[spec.code]
            shock = self._rng.gauss(0.0, spec.sigma)
            price = round(prev * (1.0 + shock), spec.decimals)
            self._last_prices[spec.code] = price
            if spec.base_volume > 0:
                volume: int | None = int(spec.base_volume * self._rng.uniform(0.6, 1.4))
            else:
                volume = 0
            ticks.append(
                MarketTick(
                    symbol=spec.code,
                    name=spec.name,
                    asset_class=spec.asset_class,
                    currency=spec.currency,
                    price=price,
                    volume=volume,
                    observed_at=now,
                    collected_at=now,
                    source=self.source_name,
                )
            )
        return ticks

    @staticmethod
    def _inject_missing(ticks: list[MarketTick]) -> list[MarketTick]:
        """KOSDAQ 응답 누락 + EURKRW 가격 결측(NULL) 주입."""
        out: list[MarketTick] = []
        for tick in ticks:
            if tick.symbol == "KOSDAQ":
                continue
            if tick.symbol == "EURKRW":
                tick = replace(tick, price=None)
            out.append(tick)
        return out

    def _inject_anomaly(self, ticks: list[MarketTick]) -> list[MarketTick]:
        """USDKRW에 +18% 급등 스파이크 주입(원장에 반영하지 않아 다음 사이클 기준가는 유지)."""
        out: list[MarketTick] = []
        for tick in ticks:
            if tick.symbol == "USDKRW" and tick.price is not None:
                tick = replace(tick, price=round(tick.price * 1.18, 2))
            out.append(tick)
        return out


def parse_frankfurter_rates(payload: dict, now: datetime) -> list[MarketTick]:
    """Frankfurter(ECB) 응답을 원화 환율 틱으로 변환한다."""
    rates = payload.get("rates") if isinstance(payload, dict) else None
    try:
        usd_krw = float(rates["KRW"])
        eur_usd = float(rates["EUR"])
        jpy_usd = float(rates["JPY"])
    except (KeyError, TypeError, ValueError) as exc:
        raise NonRetryableCollectionError(f"live API 응답 스키마가 예상과 다릅니다: {exc}") from exc
    if min(usd_krw, eur_usd, jpy_usd) <= 0:
        raise NonRetryableCollectionError("live API 응답에 0 이하 환율이 포함되어 있습니다.")
    eur_krw = round(usd_krw / eur_usd, 2)
    jpy100_krw = round(usd_krw / jpy_usd * 100.0, 2)
    return [
        MarketTick("USDKRW", "원/달러 환율", "fx", "KRW", round(usd_krw, 2), None, now, now, "live"),
        MarketTick("EURKRW", "유로/원 환율", "fx", "KRW", eur_krw, None, now, now, "live"),
        MarketTick("JPY100KRW", "엔/원 환율(100엔)", "fx", "KRW", jpy100_krw, None, now, now, "live"),
    ]


class LiveMarketSource:
    """ECB 기준환율(Frankfurter) 공개 API 기반 실제 환율 수집 소스."""

    source_name = "live"

    def __init__(self, timeout_s: float = 5.0, url: str = FRANKFURTER_URL) -> None:
        self.timeout_s = timeout_s
        self.url = url

    def expected_symbols(self) -> list[str]:
        return ["USDKRW", "EURKRW", "JPY100KRW"]

    def fetch(self, now: datetime) -> list[MarketTick]:
        request = urllib.request.Request(self.url, headers={"User-Agent": "finops-monitor/1.0"})
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            raise TransientCollectionError(f"live API request failed: {exc}") from exc
        return parse_frankfurter_rates(payload, now)


def build_feed(
    source: str,
    *,
    scenario: str = "normal",
    seed: int = 7,
    cycle: int = 0,
    last_prices: dict[str, float] | None = None,
) -> SimulatedFeed | LiveMarketSource:
    if source == "sim":
        return SimulatedFeed(scenario=scenario, seed=seed, cycle=cycle, last_prices=last_prices)
    if source == "live":
        return LiveMarketSource()
    raise ValueError(f"지원하지 않는 수집 소스입니다: {source} (지원: sim, live)")
