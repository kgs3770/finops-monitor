# finops-monitor

[![CI](https://github.com/kgs3770/finops-monitor/actions/workflows/ci.yml/badge.svg)](https://github.com/kgs3770/finops-monitor/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![Runtime deps](https://img.shields.io/badge/runtime%20deps-0%20(stdlib)-2dd4bf)
![License](https://img.shields.io/badge/License-MIT-34d399)

> **금융 배치·시세 수집 파이프라인의 장애 감지 · 자동 복구 · DLQ 재처리 · SLA 모니터링 시스템**
>
> Python 표준 라이브러리만으로 동작하는 **무설치 실행형(finops-monitor)** 운영 모니터링 도구입니다.
> SQLite 기본 실행 + MySQL 8.0 운영 스키마/쿼리 계층, Prometheus `/metrics`, 실시간 웹 대시보드까지 포함합니다.

## 구현 화면

![finops-monitor 실시간 웹 대시보드](docs/finops_monitor_dashboard.png)

*실시간 웹 대시보드 — 배치 실행 KPI, 심볼 시세 시계열, SLA 알림, 배치 실행 이력, DLQ 재처리 현황*

---

## 1. 왜 만들었나

금융 IT 운영에서 **배치(Batch)와 시세 수집 파이프라인**은 장 마감 후 정산·리스크 집계의 기준 데이터를 만드는 핵심 경로입니다. 이 경로에서는 다음과 같은 장애가 반복됩니다.

| 현장에서 실제로 벌어지는 일 | 운영자가 겪는 문제 |
|---|---|
| 업스트림(시세 벤더·내부 API) 타임아웃이 간헐적으로 발생 | 새벽에 로그를 뒤져 "재시도했어야 했나"를 사후 판단 |
| 일시 장애가 길어져 배치가 통째로 실패 | 실패한 요청 파라미터를 잃어버려 수동 재수집에 시간 소모 |
| 응답은 왔지만 특정 심볼이 누락되거나 `NULL`로 내려옴 | 부분 실패가 정상처럼 적재되어 정산 금액이 틀어짐 |
| 환율·금리 급변동(또는 벤더 오류로 인한 0원/음수)이 그대로 유입 | 이상치가 원장에 들어간 뒤에야 발견 |
| 배치가 SLA(처리 시간·데이터 신선도)를 넘겼는데 아무도 모름 | 장애 대응이 고객 문의로 시작됨 |

`finops-monitor`는 이 다섯 가지 문제를 **한 파이프라인 안에서** 해결합니다.

1. **수집(Collector)** — 모의 시세/환율/금리 피드와 실제 공개 환율 API(선택)
2. **재시도(Retry)** — Exponential Backoff + Full Jitter로 일시 장애 자동 복구
3. **DLQ(Dead-Letter Queue)** — 재시도 후에도 실패하는 건은 요청 파라미터와 함께 격리, CLI/API로 재처리
4. **검증(Validator)** — 결측·0 이하 가격·음수 거래량·지연·직전 대비 급변동·Z-score 이상치 탐지 후 **격리(REJECTED) 감사 보존**
5. **SLA 모니터링 + 알림 + 대시보드** — 처리 시간·데이터 지연·제외 비율 위반을 알림으로 남기고 웹/API/Prometheus로 노출

단순한 "데이터 수집 스크립트"가 아니라, **장애를 감지하고 → 격리하고 → 재처리하고 → 증적으로 남기는 운영 흐름 전체**를 코드와 테스트로 구현하는 데 초점을 맞췄습니다.

---

## 2. 아키텍처

```mermaid
flowchart LR
    subgraph Trigger["트리거"]
        CLI["CLI: run-batch / check-sla / replay-dlq"]
        CRON["스케줄러(cron 등)"]
    end

    subgraph Pipeline["배치 파이프라인 (MarketBatchPipeline)"]
        COL["Collector\nSimulatedFeed / LiveMarketSource"]
        RETRY["Retry\nExponential Backoff + Full Jitter"]
        VAL["Validator\n결측·0이하·지연·변동률·Z-score"]
        STORE["Storage\nSQLite / MySQL 8.0"]
        SLA["SLA Evaluator\n처리시간·데이터지연·제외비율"]
        ALERT["Alert\nCRITICAL / WARNING"]
    end

    DLQ[("DLQ\ndlq_message")]
    REPLAY["DLQ 재처리\nreplay-dlq / POST /api/dlq/replay"]
    TICK[("market_tick\nVALID / REJECTED 감사 보존")]
    RUN[("batch_run\n실행 이력")]
    ISSUE[("validation_issue\n규칙 위반 이력")]

    subgraph Serving["관제 계층"]
        API["HTTP API\n/health /metrics /api/*"]
        DASH["웹 대시보드\n실시간 관제"]
        PROM["Prometheus scrape"]
    end

    CLI --> COL
    CRON --> COL
    COL --> RETRY
    RETRY -- "성공" --> VAL
    RETRY -- "재시도 소진 / 영구 실패" --> DLQ
    DLQ --> ALERT
    VAL -- "VALID" --> TICK
    VAL -- "REJECTED (격리)" --> TICK
    VAL -- "위반 이슈" --> ISSUE
    VAL --> SLA
    SLA --> ALERT
    STORE --- RUN
    STORE --- TICK
    STORE --- ISSUE
    STORE --- DLQ
    ALERT --> STORE
    DLQ --> REPLAY
    REPLAY -- "normal 시나리오로 재수집" --> Pipeline
    STORE --> API
    STORE --> PROM
    API --> DASH
```

### 처리 흐름 (한 사이클)

1. `run-batch`가 사이클 번호를 자동 증가시키며 수집을 시작합니다. 시뮬레이션 피드는 직전 유효 가격(`market_tick`의 최신 `VALID`)에서 이어서 가격을 생성합니다.
2. 수집이 실패하면 **Full Jitter 백오프**로 재시도합니다. 모든 시도가 실패하면 `batch_run(status=FAILED)`를 남기고, 요청 파라미터(`payload`)를 `dlq_message`에 적재한 뒤 `PERMANENT_FAILURE(CRITICAL)` 알림을 생성합니다.
3. 수집에 성공하면 **검증 규칙**으로 틱별 판정을 내립니다. `ERROR`가 하나라도 있으면 해당 틱은 `REJECTED` 상태로 **격리 보존**하고 유효 이력(Z-score 계산 대상)에서 제외합니다.
4. 실행 이력·틱·이슈를 저장한 뒤 **이상치(`ANOMALY`) / 품질(`DATA_QUALITY`) 알림**과 **SLA 평가(처리시간·제외 비율·데이터 지연)**를 수행합니다.
5. `replay-dlq` 또는 대시보드의 **재처리 버튼**은 DLQ 항목의 `payload`를 읽어 정상 시나리오로 재수집합니다. 성공하면 `REPLAYED` + `replay_run_id`로 연결되어 감사 추적이 가능합니다.

---

## 3. 핵심 기능

### 3.1 수집기 + 장애 시뮬레이션

`collector.py`는 8개 심볼(코스피200·코스닥 지수, 원/달러·유로/원·엔/원 환율, 국고채 3년·미국 10년 금리, 대표 종목)을 시드 기반으로 결정적으로 생성합니다. `--scenario`로 운영 장애를 재현할 수 있습니다.

| 시나리오 | 재현하는 장애 | 기대 결과 |
|---|---|---|
| `normal` | 정상 수집 | `SUCCESS` |
| `transient` | 첫 2회 시도 타임아웃, 3회차 성공 | `RECOVERED` (attempts=3, `재시도 2회`) |
| `permanent` | 업스트림 503 지속 | 재시도 소진 → `FAILED` + DLQ + `PERMANENT_FAILURE` |
| `delay` | 응답 지연 4,200ms | 데이터는 정상이나 `SLA_DURATION` 초과 |
| `missing` | 코스닥 응답 누락 + 유로/원 가격 `NULL` | `PARTIAL` + `DATA_QUALITY` + `SLA_REJECT_RATIO` |
| `anomaly` | 원/달러 +18% 스파이크 | 해당 틱 `REJECTED` 격리 + `ANOMALY` (기준가는 오염되지 않음) |
| `chaos` | 위 6개를 사이클마다 순환 | 6회 실행 시 `SUCCESS, RECOVERED, PARTIAL, PARTIAL, SUCCESS, FAILED` |

`--source live`를 주면 ECB 기준환율 공개 API(Frankfurter, API 키 불필요)로 실제 USD/KRW·EUR/KRW·JPY(100)/KRW를 수집합니다. 실패 시 `TransientCollectionError`로 재시도 계층에 그대로 연결됩니다.

### 3.2 데이터 정합성 검증 규칙

| 규칙 | 심각도 | 기준(기본값) | 조치 |
|---|---|---|---|
| `MISSING_TICK` | ERROR | 기대 심볼이 응답에 없음 | 누락으로 집계, 제외 비율에 반영 |
| `NULL_PRICE` | ERROR | 가격이 `NULL`/비숫자 | 틱 격리 |
| `NON_POSITIVE_PRICE` | ERROR | 가격 ≤ 0 | 틱 격리 |
| `NEGATIVE_VOLUME` | ERROR | 거래량 < 0 | 틱 격리 |
| `NULL_VOLUME` | WARNING | 거래량 `NULL`(금리 등) | 저장하되 경고 기록 |
| `STALE_DATA` | ERROR | 관측 시각 지연 > 120초 | 틱 격리 |
| `CHANGE_RATE_OUTLIER` | ERROR | 직전 유효가 대비 변동률 > ±5% | 틱 격리 + 최초 1건은 `ANOMALY` 알림 |
| `ZSCORE_OUTLIER` | ERROR | 최근 20개 이력 대비 \|Z\| > 5.0 (이력 5개 이상) | 틱 격리 + `ANOMALY` 알림 |

> **설계 포인트 — 검증 실패는 DLQ가 아니라 "격리(REJECTED) 보존"**
> DLQ는 *수집 자체가 실패해서 처리할 데이터가 없는* 경우(재처리 대상)이고, 검증 실패는 *데이터는 있으나 신뢰할 수 없는* 경우입니다. 후자는 원본 값을 `REJECTED`로 보존하고 이슈 이력을 남겨야 사후 감사(어떤 값이 왜 튀었는지)가 가능하므로 별도 경로로 다룹니다.

### 3.3 Exponential Backoff + Full Jitter & DLQ

```text
failed_attempt번째 실패 후 대기 상한 = min(max_delay_s, base_delay_s × multiplier^(failed_attempt-1))
실제 대기 시간 = uniform(0, 상한)          # AWS Architecture Blog의 Full Jitter
```

- 기본값: `max_attempts=4`, `base_delay_s=0.2`, `multiplier=2.0`, `max_delay_s=5.0` → 최대 대기 상한 0.2 / 0.4 / 0.8초
- Jitter를 넣는 이유: 여러 배치 인스턴스가 같은 시각에 장애를 만나면 **동시 재시도(thundering herd)** 가 업스트림을 다시 무너뜨릴 수 있기 때문입니다.
- `NonRetryableCollectionError`(예: 인증 실패·스키마 불일치)는 **재시도 없이 즉시** DLQ로 보냅니다.
- DLQ(`dlq_message`)는 `PENDING → REPLAYED | DISCARDED` 상태를 가지며, 재처리 실패 시 `PENDING`을 유지하고 `last_error`를 갱신합니다.

### 3.4 SLA 모니터링과 알림

SLA 정책은 DB의 `sla_policy` 테이블이 단일 진실 원천(SSOT)입니다.

| SLA 항목 | 기본 기준 | 위반 시 알림 | 심각도 |
|---|---|---|---|
| 처리 시간 | ≤ 3,000ms | `SLA_DURATION` | WARNING |
| 데이터 지연 | 최신 유효 관측 시각으로부터 ≤ 300초 | `SLA_DATA_LAG` | CRITICAL |
| 제외 비율 | (기대 − 유효) / 기대 ≤ 20% | `SLA_REJECT_RATIO` | WARNING |

그 외 `PERMANENT_FAILURE`(CRITICAL), `ANOMALY`(WARNING), `DATA_QUALITY`(WARNING) 알림이 있습니다.
`alert` 테이블의 `UNIQUE (run_id, alert_type)` 제약과 애플리케이션 중복 검사로 **같은 실행·같은 유형의 알림은 한 번만** 적재됩니다(멱등).

`check-sla`는 cron/CI에서 그대로 쓸 수 있도록 종료 코드를 돌려줍니다. **0 = 정상, 2 = SLA 위반**.

### 3.5 HTTP API · 웹 대시보드 · Prometheus

`server.py`는 Python 표준 라이브러리 `http.server.ThreadingHTTPServer`만 사용합니다(외부 의존성 0).

| Method | Path | 설명 |
|---|---|---|
| GET | `/` | 실시간 운영 관제 대시보드 (다크 테마, 5초 자동 갱신, 외부 CDN 없음) |
| GET | `/health` | 헬스체크. `ok` / `degraded`(DLQ 대기 또는 최근 실행 실패) |
| GET | `/metrics` | Prometheus 텍스트 exposition (`finops_batch_runs_total`, `finops_dlq_pending`, `finops_sla_breached_runs_total` 등) |
| GET | `/api/runs?limit=20` | 배치 실행 이력 목록 |
| GET | `/api/runs/<run_id>` | 실행 상세 + 검증 이슈 + 알림 |
| GET | `/api/dlq?status=PENDING` | DLQ 목록 (`PENDING`/`REPLAYED`/`DISCARDED`/`all`) |
| POST | `/api/dlq/replay` | DLQ 재처리 (`{"id": 1}` 또는 `{"all": true}`) |
| GET | `/api/alerts?unack=1` | 알림 목록 |
| POST | `/api/alerts/ack` | 알림 확인 처리 (`{"id": 1}` 또는 `{"all": true}`) |
| GET | `/api/summary` | 대시보드용 요약(KPI·심볼 시계열·실행·알림·DLQ·SLA 정책) |

대시보드 구성: **KPI 카드 8종**(실행 수/성공률/평균 처리시간/SLA 초과/DLQ 대기/미확인 알림/이상치/유효 레코드), **심볼별 SVG 시계열 차트**(격리된 이상치는 빨간 점으로 표시), **알림 패널**(개별/전체 확인), **배치 실행 이력**(상태 배지·SLA 초과 강조), **DLQ 패널**(대시보드에서 바로 재처리 버튼 클릭).

### 3.6 MySQL 8.0 스키마와 인덱스 설계

- 기본 실행은 SQLite 단일 파일(무설치). 운영에서는 `sql/schema.sql`(MySQL 8.0)과 `mysql://user:pass@host:3306/finops_monitor` URL로 같은 저장소 인터페이스를 사용합니다(`pip install -e ".[mysql]"` + `pymysql`).
- 테이블: `batch_run`, `market_tick`, `validation_issue`, `dlq_message`, `alert`, `sla_policy`
- 주요 인덱스(상세 주석은 [`sql/schema.sql`](sql/schema.sql)):
  - `market_tick (symbol, observed_at)` — 롤링 Z-score 이력 조회와 대시보드 시계열이 모두 "심볼 고정 + 관측시각 최신순/범위" 패턴이라 복합 인덱스 하나로 정렬·범위 스캔을 처리
  - `market_tick (status, symbol, observed_at)` — VALID 데이터만 대상으로 하는 최신가/시계열 조회에서 `REJECTED` 행을 스캔 전에 제거
  - `batch_run (job_name, finished_at)` — 잡별 최신 실행 1건과 기간별 이력
  - `dlq_message (status, created_at)` — PENDING 대기 건을 오래된 순으로 재처리
  - `alert (run_id, alert_type) UNIQUE` — 알림 멱등성을 DB 레벨에서 보장
  - `alert (acknowledged, created_at)` — 미확인 알림 KPI/목록

---

## 4. 빠른 시작

```bash
# Python 3.11+ 필요. 런타임 의존성은 0개(표준 라이브러리만 사용)
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"          # 개발 도구: pytest, ruff

# 1) 스키마 초기화 (기본 DB: sqlite:///finops_monitor.db)
finops-monitor init-db

# 2) 정상 배치 5회 (롤링 이력 생성)
finops-monitor run-batch --scenario normal --cycles 5 --seed 7

# 3) 장애 시나리오 재현
finops-monitor run-batch --scenario transient --seed 7   # 자동 재시도 복구 → RECOVERED
finops-monitor run-batch --scenario anomaly   --seed 7   # +18% 스파이크 격리 → PARTIAL + ANOMALY
finops-monitor run-batch --scenario missing   --seed 7   # 누락·결측 → SLA_REJECT_RATIO
finops-monitor run-batch --scenario delay     --seed 7   # 4.2초 지연 → SLA_DURATION
finops-monitor run-batch --scenario permanent --seed 7   # 재시도 소진 → FAILED + DLQ 적재 (exit 1)

# 4) DLQ 확인 및 재처리
finops-monitor replay-dlq --list --status PENDING
finops-monitor replay-dlq --all

# 5) SLA 점검 (정상 0 / 위반 2)
finops-monitor check-sla

# 6) 대시보드 + API 서버 (http://127.0.0.1:8080)
finops-monitor serve --port 8080
```

> 설치 없이 소스에서 바로 실행하려면 `PYTHONPATH=src python -m finops_monitor ...` (또는 `pip install -e .` 후 `python -m finops_monitor ...`)를 사용합니다.
> `--db <파일경로|sqlite:///...|mysql://...>`로 DB를 지정하고, `FINOPS_DB_URL` / `FINOPS_JOB_NAME` / `FINOPS_SOURCE` / `FINOPS_SEED` 환경변수로 기본값을 바꿀 수 있습니다.
> `--max-duration-ms`, `--max-data-lag-s`, `--max-rejected-ratio`로 SLA 기준을 덮어쓸 수 있고, 변경값은 `sla_policy`에 저장됩니다.

### CLI 명령 요약

| 명령 | 설명 | 종료 코드 |
|---|---|---|
| `init-db` | 스키마 생성 + 기본 SLA 정책 시딩 | 0 |
| `run-batch` | 배치 사이클 실행 (`--source sim\|live`, `--scenario`, `--cycles`, `--seed`, `--json`) | 실패 실행 포함 시 1 |
| `check-sla` | 최신 실행 + 데이터 지연 SLA 점검 | 위반 시 2 |
| `replay-dlq` | `--list` 조회 / `--id N` 또는 `--all` 재처리 | 재처리 실패 시 1 |
| `serve` | API + 웹 대시보드 서버 | - |

---

## 5. 실제 실행 결과

### 5.1 테스트 (`pytest` + `ruff`)

실행 환경: Python 3.12.16, pytest 9.2.0, ruff 0.17.8

```text
$ pytest
........................................................................ [ 92%]
......                                                                   [100%]
78 passed in 3.71s

$ ruff check .
All checks passed!
```

| 테스트 파일 | 개수 | 검증 내용 |
|---|---:|---|
| `tests/test_collector.py` | 13 | 정상/결정성/직전가 연속성/일시·영구 장애/이상치·결측 주입/지연/chaos 회전/live 응답 파싱 |
| `tests/test_validator.py` | 10 | 결측·0이하 가격·음수 거래량·신선도·변동률·Z-score·누락 심볼·룰 분류 |
| `tests/test_retry_dlq.py` | 11 | 백오프 상한·Full Jitter 범위·재시도 복구/소진/비재시도 즉시 중단·DLQ 적재/재처리 성공·실패 유지·discard |
| `tests/test_storage.py` | 9 | 스키마/인덱스, MySQL DDL 정합성, 정책 upsert, 실행 이력, 시계열·이력 조회, 알림 멱등·확인, KPI 집계 |
| `tests/test_sla.py` | 7 | 처리시간·제외비율·데이터 지연 평가, `check-sla` 알림 생성/중복 방지, 실행 이력 없음 케이스 |
| `tests/test_pipeline.py` | 14 | 정상/일시복구/영구실패→DLQ→재처리/이상치 격리/결측/SLA 초과/chaos 6사이클/전체 재처리/정책 덮어쓰기 |
| `tests/test_api.py` | 8 | 대시보드 HTML, `/health`, `/metrics`, `/api/runs`·상세, `/api/dlq`·재처리, `/api/alerts`·확인, `/api/summary`, 오류 응답 |
| `tests/test_cli.py` | 6 | `init-db`, `run-batch`(정상·전이·영구), `replay-dlq`, `check-sla` 종료 코드, `--json` 출력 |

### 5.2 CLI 데모 실행 결과

`data/finops_demo.db` 기준 실제 출력입니다.

```text
$ finops-monitor init-db --db data/finops_demo.db
스키마 초기화 완료 — DB: sqlite:///data/finops_demo.db  job=market-data-eod
기본 SLA 정책: 처리시간 ≤ 3,000ms, 데이터 지연 ≤ 300s, 제외 비율 ≤ 20%

$ finops-monitor run-batch --db data/finops_demo.db --scenario normal --cycles 5 --seed 7
[01] cycle=0   scenario=normal    status=SUCCESS   attempts=1 fetched=8 valid=8/8 rejected=0 duration=118ms
[02] cycle=1   scenario=normal    status=SUCCESS   attempts=1 fetched=8 valid=8/8 rejected=0 duration=107ms
[03] cycle=2   scenario=normal    status=SUCCESS   attempts=1 fetched=8 valid=8/8 rejected=0 duration=108ms
[04] cycle=3   scenario=normal    status=SUCCESS   attempts=1 fetched=8 valid=8/8 rejected=0 duration=102ms
[05] cycle=4   scenario=normal    status=SUCCESS   attempts=1 fetched=8 valid=8/8 rejected=0 duration=128ms
----------------------------------------------------------------------------------------------------
요약: 5건 실행 — SUCCESS 5, RECOVERED 0, PARTIAL 0, FAILED 0 | SLA 초과 0건 | 신규 알림 0건 | DLQ 대기 0건  (SLA ≤ 3,000ms)

$ finops-monitor run-batch --db data/finops_demo.db --scenario transient --seed 7
[01] cycle=5   scenario=transient status=RECOVERED attempts=3 fetched=8 valid=8/8 rejected=0 duration=1,644ms  | 재시도 2회
----------------------------------------------------------------------------------------------------
요약: 1건 실행 — SUCCESS 0, RECOVERED 1, PARTIAL 0, FAILED 0 | SLA 초과 0건 | 신규 알림 0건 | DLQ 대기 0건  (SLA ≤ 3,000ms)

$ finops-monitor run-batch --db data/finops_demo.db --scenario anomaly --seed 7
[01] cycle=6   scenario=anomaly   status=PARTIAL   attempts=1 fetched=8 valid=7/8 rejected=1 duration=127ms  | 알림 ANOMALY
       └ [ERROR] CHANGE_RATE_OUTLIER USDKRW: 직전 대비 변동률 +17.90%이 임계치 ±5.0%를 초과했습니다.
       └ [ERROR] ZSCORE_OUTLIER USDKRW: Z-score +175.75가 임계치 ±5.0를 초과했습니다 (평균 1,463.1817).
----------------------------------------------------------------------------------------------------
요약: 1건 실행 — SUCCESS 0, RECOVERED 0, PARTIAL 1, FAILED 0 | SLA 초과 0건 | 신규 알림 1건 | DLQ 대기 0건  (SLA ≤ 3,000ms)

$ finops-monitor run-batch --db data/finops_demo.db --scenario missing --seed 7
[01] cycle=7   scenario=missing   status=PARTIAL   attempts=1 fetched=7 valid=6/8 rejected=2 duration=125ms  | SLA 초과 · 알림 DATA_QUALITY,SLA_REJECT_RATIO
       └ [ERROR] NULL_PRICE EURKRW: 가격이 결측(NULL)입니다.
       └ [ERROR] MISSING_TICK KOSDAQ: 필수 심볼 KOSDAQ이(가) 이번 수집 응답에 없습니다.
----------------------------------------------------------------------------------------------------
요약: 1건 실행 — SUCCESS 0, RECOVERED 0, PARTIAL 1, FAILED 0 | SLA 초과 1건 | 신규 알림 2건 | DLQ 대기 0건  (SLA ≤ 3,000ms)

$ finops-monitor run-batch --db data/finops_demo.db --scenario delay --seed 7
[01] cycle=8   scenario=delay     status=SUCCESS   attempts=1 fetched=8 valid=8/8 rejected=0 duration=4,200ms  | SLA 초과 · 알림 SLA_DURATION
----------------------------------------------------------------------------------------------------
요약: 1건 실행 — SUCCESS 1, RECOVERED 0, PARTIAL 0, FAILED 0 | SLA 초과 1건 | 신규 알림 1건 | DLQ 대기 0건  (SLA ≤ 3,000ms)

$ finops-monitor run-batch --db data/finops_demo.db --scenario permanent --seed 7 ; echo "exit=$?"
[01] cycle=9   scenario=permanent status=FAILED    attempts=4 fetched=0 valid=0/8 rejected=8 duration=3,046ms  | 재시도 3회 · SLA 초과 · DLQ #1 · 알림 PERMANENT_FAILURE,SLA_DURATION
       └ 최종 오류: TransientCollectionError: upstream 503 Service Unavailable (simulated permanent outage, attempt 4)
----------------------------------------------------------------------------------------------------
요약: 1건 실행 — SUCCESS 0, RECOVERED 0, PARTIAL 0, FAILED 1 | SLA 초과 1건 | 신규 알림 2건 | DLQ 대기 1건  (SLA ≤ 3,000ms)
exit=1

$ finops-monitor replay-dlq --db data/finops_demo.db --list --status PENDING
  ID  상태           시도  생성 시각                    실행 ID                              오류/결과
   1  PENDING       4  2026-12-19T16:15:59.757Z market-data-eod-c0009-227e6066     TransientCollectionError: upstream 503 Service Unavailable (simulated permanent outage, at

$ finops-monitor replay-dlq --db data/finops_demo.db --all
DLQ 재처리 결과: 1건
  [OK] dlq #1 → REPLAYED  재처리 성공 → run_id=market-data-eod-c0010-bd6bcc84
완료: 성공 1건, 실패 0건

$ finops-monitor check-sla --db data/finops_demo.db
SLA 점검 — job=market-data-eod  기준: 처리시간 ≤ 3,000ms, 데이터 지연 ≤ 300s, 제외 비율 ≤ 20.0%
최신 실행: market-data-eod-c0010-bd6bcc84  status=SUCCESS  duration=109ms  valid=8/8  finished=2026-12-19T16:16:00.865Z
결과: SLA 위반 없음 — 정상
```

### 5.3 대시보드 / API 응답 확인

`finops-monitor serve --port 8766`로 서버를 띄워 확인한 응답입니다(확인 후 서버 종료).

```text
GET /              → 200 text/html; charset=utf-8 (29,260 bytes)
GET /health        → {"status":"ok","db":"ok","job_name":"market-data-eod",
                      "latest_run":{"run_id":"market-data-eod-c0010-bd6bcc84","status":"SUCCESS","duration_ms":109,...},
                      "dlq_pending":0,"alerts_unacknowledged":6}
GET /api/summary   → kpis: total_runs=11, status_counts={SUCCESS:7, RECOVERED:1, PARTIAL:2, FAILED:1},
                      sla_breached_runs=3, valid_records=77, rejected_records=11, anomalies_detected=2
                      series: 8개 심볼 (USDKRW 격리 포인트: p=1724.13, z=175.8, chg=+0.179)
GET /metrics       → finops_batch_runs_total{job="market-data-eod",status="SUCCESS"} 7
                      finops_dlq_pending{job="market-data-eod"} 0
                      finops_sla_breached_runs_total{job="market-data-eod"} 3
POST /api/alerts/ack {"all": true} → {"acknowledged": 6}
```

대시보드 HTML 내 인라인 JavaScript는 `node --check` 구문 검사를 통과했습니다.

---

## 6. 설계 결정과 트러블슈팅

### Q1. 왜 Exponential Backoff와 DLQ를 분리했는가?

- **일시 장애**(네트워크 순단, 업스트림 5xx)는 재시도로 해결되어야 하며, 이때 대기는 지수적으로 늘리되 Jitter로 분산해야 합니다.
- **영구 장애**(업스트림 지속 중단, 잘못된 요청)는 재시도로 해결되지 않습니다. 무한 재시도는 스레드·커넥션을 고갈시키고, 즉시 버리면 **요청 파라미터를 잃어버려 수동 복구가 불가능**해집니다.
- 그래서 재시도 계층은 "몇 번 시도했는지"까지만 책임지고, 소진된 요청은 `payload`(잡명·사이클·소스·기대 심볼)와 오류 이력을 **DLQ에 영속화**합니다. 재처리는 장애 복구 후 운영자가 CLI/대시보드에서 명시적으로 트리거하며, 새 `run_id`와 연결해 `REPLAYED` 증적을 남깁니다.
- 이 분리는 테스트에서도 그대로 드러납니다: `transient`는 `RECOVERED`(재시도 2회)로 끝나고 DLQ가 비어 있으며, `permanent`만 DLQ를 만듭니다.

### Q2. 왜 검증 실패 데이터는 DLQ가 아니라 격리(REJECTED) 테이블에 두는가?

- DLQ의 본질은 "**처리할 데이터가 없음**"입니다. 검증 실패는 데이터는 존재하지만 신뢰할 수 없다는 뜻이고, 원본이 어떻게 망가졌는지(예: +18% 스파이크, `NULL`)를 보존해야 감사와 사후 분석이 가능합니다.
- `market_tick`에 `status ENUM('VALID','REJECTED')`를 두고 `validation_issue`에 규칙·측정값을 기록합니다. Z-score 이력(`price_history`)과 대시보드 라인 차트는 `VALID`만 사용하므로, 한 번 격리된 이상치가 다음 사이클 검증 기준을 오염시키지 않습니다.

### Q3. 왜 SQLite 기본 + MySQL 8.0 호환 계층인가?

- 면접/리뷰어가 `git clone` 후 별도 DB 설치 없이 **즉시 실행**할 수 있어야 하므로 기본은 SQLite 단일 파일입니다.
- 운영 환경은 MySQL 8.0이 일반적이므로 `sql/schema.sql`에 MySQL 8.0 DDL(인덱스 주석 포함)을 별도 제공하고, `storage.py`는 URL 스킴(`sqlite:///` vs `mysql://`)에 따라 placeholder(`?`↔`%s`)와 DDL 소스만 바꿔 같은 인터페이스를 제공합니다.
- SQLite와 MySQL 모두에서 동작하는 window function(`ROW_NUMBER() OVER (...)`)으로 최신 유효가·심볼별 시계열을 조회해 쿼리 차이를 줄였습니다. 테스트 `test_mysql_schema_defines_same_tables_and_indexes`로 두 스키마의 테이블·인덱스 이름이 어긋나지 않는지 검증합니다.
- (참고: 테스트 스위트는 SQLite로 실행하며, MySQL 8.0 서버에 대한 실제 연결 검증은 별도 서버 환경이 필요합니다.)

### Q4. 왜 stdlib `http.server`인가?

- 런타임 의존성 0을 유지해 어떤 환경에서도 `pip install -e .` 없이도 실행 가능하게 하려는 선택입니다. `ThreadingHTTPServer`로 요청을 병렬 처리하고, 요청마다 짧은 SQLite 연결을 열어 스레드 안전성을 확보했습니다.
- 실무에서 FastAPI/Flask로 옮길 때도 라우팅·직렬화·스토리지 호출이 분리되어 있어 `server.py`만 교체하면 됩니다.

### Q5. 타임스탬프와 멱등성은 어떻게 다뤘는가?

- 모든 시간은 밀리초 정밀도 UTC ISO-8601(`...Z`)로 저장하고, SQLite에는 TEXT, MySQL `DATETIME(3)`에는 쓰기 직전 변환합니다(`storage._out_ts`).
- 알림은 `UNIQUE (run_id, alert_type)` + `alert_exists` 선검사로 중복 적재를 막습니다. `check-sla`를 같은 시각에 반복 실행해도 신규 알림은 0건이고 기존 위반 findings만 유지됩니다(테스트로 검증).
- "최신 실행"은 `id DESC`(실행 순서)로 조회해, 시뮬레이션 지연으로 `finished_at`이 역전되는 데모 상황에서도 순서가 흔들리지 않게 했습니다.

### Q6. SLA는 왜 DB(`sla_policy`)를 SSOT로 두었나?

- 운영 중 기준을 바꾸는 일(예: 야간 배치 처리시간 3초 → 10초 완화)은 코드 배포 없이 이뤄져야 합니다. `check-sla --max-duration-ms 9000`처럼 CLI에서 덮어쓰면 `sla_policy`에 저장되어 이후 실행과 대시보드 표시에 일관되게 반영됩니다.
- 테스트에서는 같은 메커니즘으로 기준을 50ms로 낮춰 `normal` 실행이 SLA 초과가 되는 경로를 검증합니다.

### Q7. 구현 중 마주친 문제

| 문제 | 원인 | 해결 |
|---|---|---|
| 시뮬레이션 지연(4,200ms)이 실제 시계보다 미래의 `finished_at`을 만들어 최신 실행 순서가 뒤바뀜 | `finished_at = started_at + 시뮬레이션 지연` | "최신 실행" 정렬을 `finished_at` 대신 `id DESC`(실행 순서)로 변경 |
| 같은 실행에서 SLA 점검이 직전 실패 실행을 평가하는 문제(고정 시계 테스트에서 발견) | `check_sla`가 DB의 `latest_run`을 다시 조회 | `check_sla(..., run_id=...)`로 방금 저장한 실행을 명시적으로 지정 |
| `chaos` 시나리오의 이상치가 3번째 사이클(이력 2개)에서 Z-score로 잡히지 않음 | Z-score는 `min_history=5` 이상일 때만 계산(통계적 안정성) | 의도된 동작으로 유지. 대신 변동률 규칙이 즉시 탐지. 5회 이상 이력 후 `anomaly` 시나리오에서는 두 규칙 모두 발생 |
| MySQL 예약어 `TRIGGER`와 컬럼명 충돌 | `trigger` 컬럼명 | 두 스키마 모두 `trigger_type`으로 통일 |

---

## 7. 프로젝트 구조

```text
finops-monitor/
├── .github/workflows/ci.yml        # Push/PR: Python 3.11·3.12 매트릭스, ruff + pytest + CLI 스모크 테스트
├── .dockerignore / .gitignore
├── Dockerfile                      # python:3.12-slim, non-root appuser, /data 볼륨, HEALTHCHECK
├── docker-compose.yml              # 서비스 + 원샷 배치 데모(profile: batch)
├── LICENSE                         # MIT
├── pyproject.toml                  # setuptools, console script `finops-monitor`, pytest/ruff 설정
├── README.md
├── sql/
│   └── schema.sql                  # MySQL 8.0 DDL + 인덱스 설계 주석
├── src/finops_monitor/
│   ├── __init__.py / __main__.py   # 패키지 메타, python -m 진입점
│   ├── cli.py                      # init-db / run-batch / check-sla / replay-dlq / serve
│   ├── collector.py                # SimulatedFeed(장애 주입) + LiveMarketSource(ECB 공개 API)
│   ├── config.py                   # 설정 모델, SLA 정책, 시간 유틸
│   ├── dashboard.html              # 의존성 없는 실시간 관제 대시보드(HTML/CSS/SVG/JS)
│   ├── pipeline.py                 # 수집→재시도→검증→저장→알림→SLA→DLQ→재처리 오케스트레이션
│   ├── retry_dlq.py                # RetryPolicy(Full Jitter), execute_with_retry, DlqService
│   ├── server.py                   # ThreadingHTTPServer API + /metrics + 대시보드
│   ├── sla.py                      # SLA 평가, check_sla, 알림 생성(멱등)
│   ├── storage.py                  # SQLite/MySQL 저장소 계층, 스키마, KPI 집계
│   └── validator.py                # 검증 규칙 8종, 틱/배치 판정
└── tests/
    ├── conftest.py                 # FrozenClock, fast_config, no_sleep, pipeline 픽스처
    ├── test_collector.py           # 13
    ├── test_validator.py           # 10
    ├── test_retry_dlq.py           # 11
    ├── test_storage.py             # 9
    ├── test_sla.py                 # 7
    ├── test_pipeline.py            # 14 (통합)
    ├── test_api.py                 # 8 (실제 HTTP 서버 스레드)
    └── test_cli.py                 # 6 (subprocess로 CLI E2E)
```

---

## 8. 테스트 전략

- **단위 테스트**: 검증 규칙, 백오프/Full Jitter 수식(범위·평균 증가), 시뮬레이터 결정성, 저장소 쿼리.
- **통합 테스트**: `MarketBatchPipeline`을 `FrozenClock` + `sleep_fn` 주입으로 실행해 시간·대기를 결정적으로 만든 뒤, 장애 시나리오별 상태 전이(`SUCCESS → RECOVERED → PARTIAL → FAILED → REPLAYED`)와 DB 적재를 검증.
- **API 테스트**: 실제 `create_server(port=0)`를 스레드로 띄우고 `urllib`로 HTTP 요청을 보내 상태 코드·JSON·HTML·Prometheus 텍스트를 검증.
- **CLI E2E**: `subprocess`로 `python -m finops_monitor ...`를 실행해 종료 코드(0/1/2), 출력 문자열, `--json` 스키마를 검증.
- **시간 의존성 제거**: 실제 `time.sleep` 대신 `sleep_fn` 호출 기록으로 대기 시간을 검사(전체 테스트 약 3.5초).

---

## 9. Docker 실행

```bash
# 이미지 빌드 및 대시보드 실행 (http://localhost:8080)
docker compose up --build -d

# 데모 데이터 생성(원샷): 정상 5회 + chaos 5회 + DLQ 재처리 + SLA 점검
docker compose --profile batch run --rm finops-batch
```

- 컨테이너는 `appuser`(비루트)로 실행되며 SQLite DB는 `/data` 볼륨에 보존됩니다.
- `HEALTHCHECK`는 `/health`를 호출하고, `FINOPS_DB_URL`로 MySQL URL 전환도 가능합니다.

---

## 10. 한계와 다음 단계

- 시뮬레이션 지연은 `sleep` 대신 가상 지연(ms)으로 처리해 테스트를 빠르고 결정적으로 유지했습니다. 실환경에서는 실제 지연이 그대로 `duration_ms`에 반영됩니다.
- MySQL 8.0은 DDL과 방언 계층(`?`→`%s`, 타임스탬프 변환)을 제공하지만, CI 테스트는 SQLite로 수행합니다. 운영 전환 시 Docker MySQL 컨테이너로 통합 테스트를 추가하는 것이 다음 단계입니다.
- 알림 채널은 DB·대시보드·API·Prometheus까지입니다. Slack Webhook/이메일 노티파이어를 `alert` 생성 지점에 플러그인으로 붙일 수 있습니다.
- 대용량 운영을 위해 `market_tick` 월 단위 파티셔닝, Airflow/Kafka 연동, OpenTelemetry 트레이싱을 확장 포인트로 남겨 두었습니다.

---

## License

[MIT](LICENSE)
