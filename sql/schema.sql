-- ============================================================================
-- finops-monitor — MySQL 8.0 운영 스키마
-- ----------------------------------------------------------------------------
-- SQLite는 storage.py 내장 DDL로 무설치 실행하고, 운영 MySQL 8.0에서는 이 파일을 사용한다.
--   mysql -u finops -p finops_monitor < sql/schema.sql
-- 또는 앱에서 FINOPS_DB_URL=mysql://user:pass@host:3306/finops_monitor 로 전환한다.
--
-- 인덱스 설계 요약
--   1) market_tick (symbol, observed_at)
--      * 롤링 Z-score 이력 조회(최근 N건)와 대시보드 시계열 조회가 모두
--        "심볼 고정 + 관측시각 범위/최신순" 패턴이므로 복합 인덱스로 정렬·범위 스캔을 한 번에 처리한다.
--   2) market_tick (run_id)
--      * 특정 배치 실행의 수집 원장을 추적(감사·재현)할 때 사용. FK도 이 인덱스를 탄다.
--   3) market_tick (status, symbol, observed_at)
--      * 유효(VALID) 데이터만 대상으로 하는 최신가/최신 관측시각/시계열 조회에서
--        status 선행 조건으로 격리(REJECTED) 행을 스캔 전에 제거한다.
--   4) batch_run (job_name, finished_at)
--      * 잡별 최신 실행 1건(대시보드·SLA 점검)과 기간별 이력 조회를 커버한다.
--   5) dlq_message (status, created_at)
--      * PENDING 대기 건만 골라 오래된 순으로 재처리하는 운영 쿼리의 부분 인덱스 역할.
--   6) alert (run_id, alert_type) UNIQUE
--      * 같은 실행에 동일 유형 알림이 중복 적재되지 않도록 DB 레벨에서 보장한다
--        (애플리케이션 재시도·다중 인스턴스에서도 멱등성 유지).
--   7) alert (acknowledged, created_at)
--      * 미확인 알림 개수/목록 조회(대시보드 KPI, /metrics)용.
--
-- 대용량 확장 시: market_tick 은 observed_at 월 단위 RANGE 파티셔닝과
-- 오래된 파티션 아카이브(콜드 스토리지)를 권장한다.
-- ============================================================================

CREATE TABLE IF NOT EXISTS batch_run (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    run_id VARCHAR(64) NOT NULL COMMENT '실행 고유 ID (예: market-data-eod-c0003-1a2b3c4d)',
    job_name VARCHAR(64) NOT NULL COMMENT '배치 작업명',
    source_mode VARCHAR(16) NOT NULL COMMENT '수집 소스: sim | live',
    scenario VARCHAR(32) NOT NULL DEFAULT 'normal' COMMENT '장애 시나리오(chaos면 chaos:<실제>)',
    cycle INT NOT NULL DEFAULT 0 COMMENT '사이클 번호',
    trigger_type VARCHAR(16) NOT NULL DEFAULT 'cli' COMMENT '실행 트리거: cli | dlq_replay | api',
    started_at DATETIME(3) NOT NULL,
    finished_at DATETIME(3) NOT NULL,
    duration_ms INT NOT NULL COMMENT '시뮬레이션 지연 + 처리시간(ms)',
    attempt_count INT NOT NULL DEFAULT 1 COMMENT '재시도 포함 총 시도 횟수',
    records_expected INT NOT NULL DEFAULT 0 COMMENT '기대 심볼 수',
    records_fetched INT NOT NULL DEFAULT 0 COMMENT '실제 수신 틱 수',
    records_valid INT NOT NULL DEFAULT 0 COMMENT '검증 통과 틱 수',
    records_rejected INT NOT NULL DEFAULT 0 COMMENT '격리 틱 + 누락 심볼 수',
    status ENUM('SUCCESS', 'RECOVERED', 'PARTIAL', 'FAILED') NOT NULL COMMENT 'SUCCESS | RECOVERED(재시도 복구) | PARTIAL(일부 격리) | FAILED(DLQ 적재)',
    sla_breached TINYINT(1) NOT NULL DEFAULT 0,
    error_message VARCHAR(500) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uq_batch_run_run_id (run_id),
    KEY idx_batch_run_job_finished (job_name, finished_at),
    KEY idx_batch_run_status (status)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '배치 실행 이력';

CREATE TABLE IF NOT EXISTS market_tick (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    run_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32) NOT NULL COMMENT '심볼 코드 (KOSPI200, USDKRW, 005930 등)',
    name VARCHAR(100) NOT NULL,
    asset_class VARCHAR(16) NOT NULL COMMENT 'index | fx | rate | equity',
    currency VARCHAR(8) NOT NULL COMMENT 'KRW | %',
    price DECIMAL(18, 4) NULL COMMENT 'NULL 허용: 결측도 격리 대상으로 보존',
    volume BIGINT NULL,
    change_rate DECIMAL(10, 6) NULL COMMENT '직전 유효가 대비 변동률',
    zscore DECIMAL(10, 4) NULL COMMENT '롤링 이력 기반 Z-score',
    observed_at DATETIME(3) NOT NULL COMMENT '데이터 관측 시각(UTC)',
    collected_at DATETIME(3) NOT NULL COMMENT '수집 시각(UTC)',
    source VARCHAR(16) NOT NULL,
    status ENUM('VALID', 'REJECTED') NOT NULL COMMENT 'VALID: 원장 반영 / REJECTED: 이상치·품질 오류로 격리',
    PRIMARY KEY (id),
    KEY idx_tick_symbol_observed (symbol, observed_at),
    KEY idx_tick_run (run_id),
    KEY idx_tick_status_symbol (status, symbol, observed_at),
    CONSTRAINT fk_tick_run FOREIGN KEY (run_id) REFERENCES batch_run (run_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '수집 시세 원장 (격리 행 포함 감사 보존)';

CREATE TABLE IF NOT EXISTS validation_issue (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    run_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32) NULL,
    rule VARCHAR(32) NOT NULL COMMENT 'MISSING_TICK | NULL_PRICE | NON_POSITIVE_PRICE | NEGATIVE_VOLUME | NULL_VOLUME | STALE_DATA | CHANGE_RATE_OUTLIER | ZSCORE_OUTLIER',
    severity ENUM('ERROR', 'WARNING') NOT NULL,
    message VARCHAR(500) NOT NULL,
    value DECIMAL(18, 6) NULL COMMENT '위반 측정값(변동률, Z-score, 지연초 등)',
    created_at DATETIME(3) NOT NULL,
    PRIMARY KEY (id),
    KEY idx_issue_run (run_id),
    KEY idx_issue_rule (rule),
    CONSTRAINT fk_issue_run FOREIGN KEY (run_id) REFERENCES batch_run (run_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '검증 규칙 위반 이력';

CREATE TABLE IF NOT EXISTS dlq_message (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    run_id VARCHAR(64) NOT NULL COMMENT '실패한 원본 실행 ID',
    job_name VARCHAR(64) NOT NULL,
    symbol VARCHAR(32) NULL COMMENT 'NULL이면 배치 전체 실패',
    payload JSON NOT NULL COMMENT '재처리에 필요한 요청 파라미터(잡·사이클·소스·기대 심볼)',
    error VARCHAR(1000) NOT NULL COMMENT '최초 최종 실패 오류',
    attempts INT NOT NULL DEFAULT 1,
    status ENUM('PENDING', 'REPLAYED', 'DISCARDED') NOT NULL DEFAULT 'PENDING',
    created_at DATETIME(3) NOT NULL,
    replayed_at DATETIME(3) NULL,
    replay_run_id VARCHAR(64) NULL COMMENT '재처리로 생성된 실행 ID',
    last_error VARCHAR(1000) NULL COMMENT '재처리 시도 실패 오류',
    PRIMARY KEY (id),
    KEY idx_dlq_status_created (status, created_at),
    KEY idx_dlq_run (run_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = 'Dead-Letter Queue (영구 실패 건 격리·재처리)';

CREATE TABLE IF NOT EXISTS alert (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    run_id VARCHAR(64) NULL COMMENT '관련 실행 ID (실행 이력이 없을 때 NULL 가능)',
    alert_type VARCHAR(32) NOT NULL COMMENT 'PERMANENT_FAILURE | ANOMALY | DATA_QUALITY | SLA_DURATION | SLA_REJECT_RATIO | SLA_DATA_LAG',
    severity ENUM('CRITICAL', 'WARNING', 'INFO') NOT NULL,
    message VARCHAR(1000) NOT NULL,
    details JSON NULL,
    created_at DATETIME(3) NOT NULL,
    acknowledged TINYINT(1) NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE KEY uq_alert_run_type (run_id, alert_type),
    KEY idx_alert_created (created_at),
    KEY idx_alert_ack (acknowledged, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '운영 알림 이력';

CREATE TABLE IF NOT EXISTS sla_policy (
    job_name VARCHAR(64) NOT NULL,
    max_duration_ms INT NOT NULL COMMENT 'SLA 최대 처리시간(ms)',
    max_data_lag_s INT NOT NULL COMMENT 'SLA 최대 데이터 지연(초)',
    max_rejected_ratio DECIMAL(5, 4) NOT NULL COMMENT 'SLA 최대 제외 비율(0~1)',
    updated_at DATETIME(3) NOT NULL,
    PRIMARY KEY (job_name)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci COMMENT = '작업별 SLA 정책';
