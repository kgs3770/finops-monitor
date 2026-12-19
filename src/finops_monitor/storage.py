"""영속 계층.

- 기본: SQLite 단일 파일(설치 불필요).
- MySQL 8.0: `mysql://user:pass@host:3306/db` URL + sql/schema.sql DDL로 동일 인터페이스 사용.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import urllib.parse
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .config import DEFAULT_JOB_NAME, SlaPolicy, iso, parse_iso, utc_now

SCHEMA_VERSION = "1.0.0"

SQLITE_DDL = """
CREATE TABLE IF NOT EXISTS batch_run (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL UNIQUE,
    job_name TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    scenario TEXT NOT NULL DEFAULT 'normal',
    cycle INTEGER NOT NULL DEFAULT 0,
    trigger_type TEXT NOT NULL DEFAULT 'cli',
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    duration_ms INTEGER NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 1,
    records_expected INTEGER NOT NULL DEFAULT 0,
    records_fetched INTEGER NOT NULL DEFAULT 0,
    records_valid INTEGER NOT NULL DEFAULT 0,
    records_rejected INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('SUCCESS', 'RECOVERED', 'PARTIAL', 'FAILED')),
    sla_breached INTEGER NOT NULL DEFAULT 0,
    error_message TEXT
);
CREATE INDEX IF NOT EXISTS idx_batch_run_job_finished ON batch_run (job_name, finished_at);
CREATE INDEX IF NOT EXISTS idx_batch_run_status ON batch_run (status);

CREATE TABLE IF NOT EXISTS market_tick (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    name TEXT NOT NULL,
    asset_class TEXT NOT NULL,
    currency TEXT NOT NULL,
    price REAL,
    volume INTEGER,
    change_rate REAL,
    zscore REAL,
    observed_at TEXT NOT NULL,
    collected_at TEXT NOT NULL,
    source TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('VALID', 'REJECTED')),
    FOREIGN KEY (run_id) REFERENCES batch_run (run_id)
);
CREATE INDEX IF NOT EXISTS idx_tick_symbol_observed ON market_tick (symbol, observed_at);
CREATE INDEX IF NOT EXISTS idx_tick_run ON market_tick (run_id);
CREATE INDEX IF NOT EXISTS idx_tick_status_symbol ON market_tick (status, symbol, observed_at);

CREATE TABLE IF NOT EXISTS validation_issue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    symbol TEXT,
    rule TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('ERROR', 'WARNING')),
    message TEXT NOT NULL,
    value REAL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_issue_run ON validation_issue (run_id);
CREATE INDEX IF NOT EXISTS idx_issue_rule ON validation_issue (rule);

CREATE TABLE IF NOT EXISTS dlq_message (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    job_name TEXT NOT NULL,
    symbol TEXT,
    payload TEXT NOT NULL,
    error TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'REPLAYED', 'DISCARDED')),
    created_at TEXT NOT NULL,
    replayed_at TEXT,
    replay_run_id TEXT,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS idx_dlq_status_created ON dlq_message (status, created_at);

CREATE TABLE IF NOT EXISTS alert (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('CRITICAL', 'WARNING', 'INFO')),
    message TEXT NOT NULL,
    details TEXT,
    created_at TEXT NOT NULL,
    acknowledged INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_alert_run_type ON alert (run_id, alert_type);
CREATE INDEX IF NOT EXISTS idx_alert_created ON alert (created_at);
CREATE INDEX IF NOT EXISTS idx_alert_ack ON alert (acknowledged, created_at);

CREATE TABLE IF NOT EXISTS sla_policy (
    job_name TEXT PRIMARY KEY,
    max_duration_ms INTEGER NOT NULL,
    max_data_lag_s INTEGER NOT NULL,
    max_rejected_ratio REAL NOT NULL,
    updated_at TEXT NOT NULL
);
"""

JSON_FIELDS = {"payload", "details"}
_RUN_STATUSES = ("SUCCESS", "RECOVERED", "PARTIAL", "FAILED")


class StorageError(Exception):
    """영속 계층 설정/연결 오류."""


class Storage:
    """SQLite/MySQL 공용 저장소."""

    def __init__(self, target: str | Path = "finops_monitor.db") -> None:
        url = str(target)
        self.url = url
        self._lock = threading.RLock()
        self.path: str | None = None
        self._mysql_url: str | None = None
        self._conn: Any = None
        if url.startswith("mysql://") or url.startswith("mysql+pymysql://"):
            self.backend = "mysql"
            self._mysql_url = url
            self.placeholder = "%s"
            self._conn = self._connect_mysql()
        else:
            self.backend = "sqlite"
            if url.startswith("sqlite:///"):
                self.path = url[len("sqlite:///") :] or ":memory:"
            elif url.startswith("sqlite://"):
                self.path = url[len("sqlite://") :] or ":memory:"
            else:
                self.path = url
            self.placeholder = "?"
            self._conn = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
            self._conn.row_factory = sqlite3.Row
            self._conn.execute("PRAGMA foreign_keys = ON")

    # ------------------------------------------------------------------ 연결/유틸
    def _connect_mysql(self) -> Any:
        try:
            import pymysql
            import pymysql.cursors
        except ImportError as exc:  # pragma: no cover - 드라이버 미설치 환경 안내
            raise StorageError(
                "MySQL 백엔드는 pymysql 드라이버가 필요합니다: pip install 'finops-monitor[mysql]'"
            ) from exc  # pragma: no cover
        parsed = urllib.parse.urlparse(self._mysql_url or "")
        return pymysql.connect(  # pragma: no cover - 실제 MySQL 서버 필요
            host=parsed.hostname or "127.0.0.1",
            port=parsed.port or 3306,
            user=parsed.username or "root",
            password=parsed.password or "",
            database=(parsed.path or "/").lstrip("/"),
            charset="utf8mb4",
            cursorclass=pymysql.cursors.DictCursor,
            autocommit=False,
        )

    def __enter__(self) -> Storage:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            if self._conn is None:
                return
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
            self._conn = None

    def _render(self, sql: str) -> str:
        if self.backend == "mysql":
            return sql.replace("?", "%s")
        return sql

    def _out_ts(self, value: str | None) -> str | None:
        """쓰기 직전 타임스탬프 정규화 (MySQL DATETIME(3)은 T/Z를 받지 않음)."""
        if value is None or self.backend != "mysql":
            return value
        dt = parse_iso(value).astimezone(UTC)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

    def _normalize_row(self, row: dict) -> dict:
        out: dict[str, Any] = {}
        for key, value in row.items():
            if self.backend == "mysql" and isinstance(value, datetime):
                value = iso(value.replace(tzinfo=UTC))
            if key in JSON_FIELDS and isinstance(value, str) and value:
                try:
                    value = json.loads(value)
                except json.JSONDecodeError:
                    pass
            out[key] = value
        return out

    def _query(self, sql: str, params: tuple = ()) -> list[dict]:
        with self._lock:
            if self.backend == "sqlite":
                cur = self._conn.execute(sql, params)
                rows = [dict(r) for r in cur.fetchall()]
                cur.close()
                return [self._normalize_row(r) for r in rows]
            with self._conn.cursor() as cur:  # pragma: no cover - MySQL 경로
                cur.execute(self._render(sql), params)
                rows = list(cur.fetchall())
            return [self._normalize_row(r) for r in rows]

    def _one(self, sql: str, params: tuple = ()) -> dict | None:
        rows = self._query(sql, params)
        return rows[0] if rows else None

    def _scalar(self, sql: str, params: tuple = (), default: Any = None) -> Any:
        row = self._one(sql, params)
        if not row:
            return default
        value = next(iter(row.values()))
        return default if value is None else value

    def _execute(self, sql: str, params: tuple = ()) -> int:
        """쓰기 실행 후 lastrowid(없으면 rowcount)를 반환."""
        with self._lock:
            if self.backend == "sqlite":
                cur = self._conn.execute(sql, params)
                self._conn.commit()
                last_id = cur.lastrowid if cur.lastrowid else cur.rowcount
                cur.close()
                return int(last_id or 0)
            with self._conn.cursor() as cur:  # pragma: no cover - MySQL 경로
                cur.execute(self._render(sql), params)
                last_id = cur.lastrowid if cur.lastrowid else cur.rowcount
            self._conn.commit()
            return int(last_id or 0)

    def _execute_many(self, sql: str, rows: list[tuple]) -> None:
        if not rows:
            return
        with self._lock:
            if self.backend == "sqlite":
                self._conn.executemany(sql, rows)
                self._conn.commit()
                return
            with self._conn.cursor() as cur:  # pragma: no cover - MySQL 경로
                cur.executemany(self._render(sql), rows)
            self._conn.commit()

    # ------------------------------------------------------------------ 스키마
    def init_schema(self) -> None:
        if self.backend == "sqlite":
            with self._lock:
                self._conn.executescript(SQLITE_DDL)
                self._conn.commit()
            return
        ddl_path = self._mysql_ddl_path()
        script = ddl_path.read_text(encoding="utf-8")
        cleaned = "\n".join(line for line in script.splitlines() if not line.strip().startswith("--"))
        for statement in cleaned.split(";"):
            stmt = statement.strip()
            if not stmt:
                continue
            with self._lock:  # pragma: no cover - MySQL 경로
                with self._conn.cursor() as cur:
                    cur.execute(stmt)
                self._conn.commit()

    def _mysql_ddl_path(self) -> Path:
        candidates = [
            Path(__file__).resolve().parents[2] / "sql" / "schema.sql",
            Path.cwd() / "sql" / "schema.sql",
        ]
        for path in candidates:
            if path.exists():
                return path
        raise StorageError("MySQL DDL 파일(sql/schema.sql)을 찾을 수 없습니다.")

    # ------------------------------------------------------------------ SLA 정책
    def get_policy(self, job_name: str = DEFAULT_JOB_NAME) -> SlaPolicy | None:
        row = self._one("SELECT job_name, max_duration_ms, max_data_lag_s, max_rejected_ratio, updated_at FROM sla_policy WHERE job_name = ?", (job_name,))
        if not row:
            return None
        return SlaPolicy(
            job_name=row["job_name"],
            max_duration_ms=int(row["max_duration_ms"]),
            max_data_lag_s=int(row["max_data_lag_s"]),
            max_rejected_ratio=float(row["max_rejected_ratio"]),
            updated_at=row["updated_at"],
        )

    def upsert_policy(self, policy: SlaPolicy) -> None:
        updated_at = self._out_ts(policy.updated_at or iso(utc_now()))
        existing = self._one("SELECT job_name FROM sla_policy WHERE job_name = ?", (policy.job_name,))
        if existing:
            self._execute(
                "UPDATE sla_policy SET max_duration_ms = ?, max_data_lag_s = ?, max_rejected_ratio = ?, updated_at = ? WHERE job_name = ?",
                (policy.max_duration_ms, policy.max_data_lag_s, policy.max_rejected_ratio, updated_at, policy.job_name),
            )
        else:
            self._execute(
                "INSERT INTO sla_policy (job_name, max_duration_ms, max_data_lag_s, max_rejected_ratio, updated_at) VALUES (?, ?, ?, ?, ?)",
                (policy.job_name, policy.max_duration_ms, policy.max_data_lag_s, policy.max_rejected_ratio, updated_at),
            )

    def seed_default_policy(self, job_name: str = DEFAULT_JOB_NAME, policy: SlaPolicy | None = None) -> SlaPolicy:
        existing = self.get_policy(job_name)
        if existing is not None:
            return existing
        base = policy or SlaPolicy(job_name=job_name)
        seeded = SlaPolicy(
            job_name=job_name,
            max_duration_ms=base.max_duration_ms,
            max_data_lag_s=base.max_data_lag_s,
            max_rejected_ratio=base.max_rejected_ratio,
            updated_at=iso(utc_now()),
        )
        self.upsert_policy(seeded)
        return self.get_policy(job_name) or seeded

    # ------------------------------------------------------------------ 배치 실행 이력
    def next_cycle(self, job_name: str) -> int:
        value = self._scalar("SELECT MAX(cycle) AS max_cycle FROM batch_run WHERE job_name = ?", (job_name,), default=-1)
        try:
            return int(value) + 1
        except (TypeError, ValueError):
            return 0

    def count_runs(self, job_name: str | None = None) -> int:
        if job_name:
            return int(self._scalar("SELECT COUNT(*) AS c FROM batch_run WHERE job_name = ?", (job_name,), default=0))
        return int(self._scalar("SELECT COUNT(*) AS c FROM batch_run", default=0))

    def insert_run(
        self,
        *,
        run_id: str,
        job_name: str,
        source_mode: str,
        scenario: str,
        cycle: int,
        trigger_type: str,
        started_at: str,
        finished_at: str,
        duration_ms: int,
        attempt_count: int,
        records_expected: int,
        records_fetched: int,
        records_valid: int,
        records_rejected: int,
        status: str,
        sla_breached: bool = False,
        error_message: str | None = None,
    ) -> None:
        self._execute(
            """INSERT INTO batch_run (
                run_id, job_name, source_mode, scenario, cycle, trigger_type, started_at, finished_at,
                duration_ms, attempt_count, records_expected, records_fetched, records_valid,
                records_rejected, status, sla_breached, error_message
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                run_id,
                job_name,
                source_mode,
                scenario,
                cycle,
                trigger_type,
                self._out_ts(started_at),
                self._out_ts(finished_at),
                duration_ms,
                attempt_count,
                records_expected,
                records_fetched,
                records_valid,
                records_rejected,
                status,
                1 if sla_breached else 0,
                error_message,
            ),
        )

    def update_run_sla(self, run_id: str, breached: bool) -> None:
        self._execute("UPDATE batch_run SET sla_breached = ? WHERE run_id = ?", (1 if breached else 0, run_id))

    def get_run(self, run_id: str) -> dict | None:
        return self._one("SELECT * FROM batch_run WHERE run_id = ?", (run_id,))

    def list_runs(self, limit: int = 20, job_name: str | None = None) -> list[dict]:
        limit = max(1, min(int(limit), 500))
        if job_name:
            return self._query(
                "SELECT * FROM batch_run WHERE job_name = ? ORDER BY id DESC LIMIT ?",
                (job_name, limit),
            )
        return self._query("SELECT * FROM batch_run ORDER BY id DESC LIMIT ?", (limit,))

    def latest_run(self, job_name: str | None = None) -> dict | None:
        runs = self.list_runs(limit=1, job_name=job_name)
        return runs[0] if runs else None

    # ------------------------------------------------------------------ 시세 틱 / 검증 이슈
    def insert_ticks(self, rows: list[dict]) -> None:
        if not rows:
            return
        params = [
            (
                r["run_id"],
                r["symbol"],
                r["name"],
                r["asset_class"],
                r["currency"],
                r.get("price"),
                r.get("volume"),
                r.get("change_rate"),
                r.get("zscore"),
                self._out_ts(r["observed_at"]),
                self._out_ts(r["collected_at"]),
                r["source"],
                r["status"],
            )
            for r in rows
        ]
        self._execute_many(
            """INSERT INTO market_tick (
                run_id, symbol, name, asset_class, currency, price, volume, change_rate, zscore,
                observed_at, collected_at, source, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            params,
        )

    def insert_issue(
        self,
        *,
        run_id: str,
        symbol: str | None,
        rule: str,
        severity: str,
        message: str,
        value: float | None,
        created_at: str,
    ) -> None:
        self._execute(
            "INSERT INTO validation_issue (run_id, symbol, rule, severity, message, value, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (run_id, symbol, rule, severity, message, value, self._out_ts(created_at)),
        )

    def list_issues(self, run_id: str) -> list[dict]:
        return self._query("SELECT * FROM validation_issue WHERE run_id = ? ORDER BY id ASC", (run_id,))

    def price_history(self, symbol: str, limit: int = 20) -> list[float]:
        """해당 심볼의 과거 유효 가격을 오름차순으로 반환한다."""
        rows = self._query(
            """SELECT price FROM (
                SELECT price, observed_at, id FROM market_tick
                WHERE symbol = ? AND status = 'VALID'
                ORDER BY observed_at DESC, id DESC LIMIT ?
            ) recent ORDER BY observed_at ASC, id ASC""",
            (symbol, max(1, int(limit))),
        )
        return [float(r["price"]) for r in rows if r["price"] is not None]

    def latest_valid_prices(self) -> dict[str, float]:
        rows = self._query(
            """SELECT symbol, price FROM (
                SELECT symbol, price, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY observed_at DESC, id DESC) AS rn
                FROM market_tick WHERE status = 'VALID'
            ) ranked WHERE rn = 1"""
        )
        return {r["symbol"]: float(r["price"]) for r in rows if r["price"] is not None}

    def latest_valid_observed_at(self, job_name: str | None = None) -> str | None:
        if job_name:
            return self._scalar(
                """SELECT MAX(observed_at) AS max_obs FROM market_tick
                   WHERE status = 'VALID' AND run_id IN (SELECT run_id FROM batch_run WHERE job_name = ?)""",
                (job_name,),
            )
        return self._scalar("SELECT MAX(observed_at) AS max_obs FROM market_tick WHERE status = 'VALID'")

    def tick_series(self, limit_per_symbol: int = 40) -> dict[str, list[dict]]:
        limit = max(1, min(int(limit_per_symbol), 500))
        rows = self._query(
            """SELECT symbol, name, asset_class, currency, price, volume, change_rate, zscore,
                      observed_at, status, run_id, id FROM (
                SELECT id, run_id, symbol, name, asset_class, currency, price, volume, change_rate, zscore,
                       observed_at, status,
                       ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY observed_at DESC, id DESC) AS rn
                FROM market_tick
            ) ranked WHERE rn <= ? ORDER BY symbol ASC, observed_at ASC, id ASC""",
            (limit,),
        )
        series: dict[str, list[dict]] = {}
        for r in rows:
            series.setdefault(r["symbol"], []).append(
                {
                    "id": r["id"],
                    "run_id": r["run_id"],
                    "t": r["observed_at"],
                    "p": r["price"],
                    "v": r["volume"],
                    "chg": r["change_rate"],
                    "z": r["zscore"],
                    "st": r["status"],
                }
            )
        return series

    def symbol_meta(self) -> list[dict]:
        return self._query(
            """SELECT symbol, name, asset_class, currency FROM (
                SELECT symbol, name, asset_class, currency, id,
                       ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY observed_at DESC, id DESC) AS rn
                FROM market_tick
            ) ranked WHERE rn = 1 ORDER BY symbol ASC"""
        )

    # ------------------------------------------------------------------ DLQ
    def enqueue_dlq(
        self,
        *,
        run_id: str,
        job_name: str,
        symbol: str | None,
        payload: dict,
        error: str,
        attempts: int,
        created_at: str,
    ) -> int:
        return self._execute(
            """INSERT INTO dlq_message (run_id, job_name, symbol, payload, error, attempts, status, created_at)
               VALUES (?, ?, ?, ?, ?, ?, 'PENDING', ?)""",
            (
                run_id,
                job_name,
                symbol,
                json.dumps(payload, ensure_ascii=False),
                error[:1000],
                attempts,
                self._out_ts(created_at),
            ),
        )

    def get_dlq(self, dlq_id: int) -> dict | None:
        return self._one("SELECT * FROM dlq_message WHERE id = ?", (dlq_id,))

    def list_dlq(self, status: str | None = "PENDING", limit: int = 50) -> list[dict]:
        limit = max(1, min(int(limit), 500))
        if status:
            return self._query(
                "SELECT * FROM dlq_message WHERE status = ? ORDER BY id DESC LIMIT ?",
                (status, limit),
            )
        return self._query("SELECT * FROM dlq_message ORDER BY id DESC LIMIT ?", (limit,))

    def mark_dlq_replayed(self, dlq_id: int, replay_run_id: str, replayed_at: str) -> None:
        self._execute(
            "UPDATE dlq_message SET status = 'REPLAYED', replayed_at = ?, replay_run_id = ?, last_error = NULL WHERE id = ?",
            (self._out_ts(replayed_at), replay_run_id, dlq_id),
        )

    def mark_dlq_retry_failed(self, dlq_id: int, error: str) -> None:
        self._execute("UPDATE dlq_message SET last_error = ? WHERE id = ?", (error[:1000], dlq_id))

    def discard_dlq(self, dlq_id: int) -> None:
        self._execute("UPDATE dlq_message SET status = 'DISCARDED' WHERE id = ?", (dlq_id,))

    # ------------------------------------------------------------------ 알림
    def alert_exists(self, run_id: str | None, alert_type: str) -> bool:
        if run_id is None:
            row = self._one("SELECT id FROM alert WHERE run_id IS NULL AND alert_type = ?", (alert_type,))
        else:
            row = self._one("SELECT id FROM alert WHERE run_id = ? AND alert_type = ?", (run_id, alert_type))
        return row is not None

    def add_alert(
        self,
        *,
        run_id: str | None,
        alert_type: str,
        severity: str,
        message: str,
        details: dict | None = None,
        created_at: str | None = None,
    ) -> dict | None:
        """알림을 저장한다. 동일 (run_id, alert_type)이 이미 있으면 None(중복 방지)."""
        if self.alert_exists(run_id, alert_type):
            return None
        created = created_at or iso(utc_now())
        alert_id = self._execute(
            "INSERT INTO alert (run_id, alert_type, severity, message, details, created_at, acknowledged) VALUES (?, ?, ?, ?, ?, ?, 0)",
            (
                run_id,
                alert_type,
                severity,
                message[:1000],
                json.dumps(details, ensure_ascii=False) if details is not None else None,
                self._out_ts(created),
            ),
        )
        return self._one("SELECT * FROM alert WHERE id = ?", (alert_id,))

    def list_alerts(
        self,
        limit: int = 20,
        unacknowledged_only: bool = False,
        run_id: str | None = None,
    ) -> list[dict]:
        limit = max(1, min(int(limit), 500))
        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if unacknowledged_only:
            clauses.append("acknowledged = 0")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        return self._query(f"SELECT * FROM alert {where} ORDER BY id DESC LIMIT ?", tuple(params))

    def ack_alert(self, alert_id: int) -> bool:
        row = self._one("SELECT id FROM alert WHERE id = ?", (alert_id,))
        if row is None:
            return False
        self._execute("UPDATE alert SET acknowledged = 1 WHERE id = ?", (alert_id,))
        return True

    def ack_all_alerts(self) -> int:
        count = int(self._scalar("SELECT COUNT(*) AS c FROM alert WHERE acknowledged = 0", default=0))
        self._execute("UPDATE alert SET acknowledged = 1 WHERE acknowledged = 0")
        return count

    # ------------------------------------------------------------------ 집계
    def kpis(self, job_name: str | None = None) -> dict:
        run_where = "WHERE job_name = ?" if job_name else ""
        run_params: tuple = (job_name,) if job_name else ()
        status_rows = self._query(f"SELECT status, COUNT(*) AS c FROM batch_run {run_where} GROUP BY status", run_params)
        status_counts = {s: 0 for s in _RUN_STATUSES}
        for row in status_rows:
            status_counts[row["status"]] = int(row["c"])
        total_runs = sum(status_counts.values())
        success_runs = status_counts["SUCCESS"] + status_counts["RECOVERED"]
        agg = self._one(
            f"""SELECT COALESCE(AVG(duration_ms), 0) AS avg_duration_ms, COALESCE(MAX(duration_ms), 0) AS max_duration_ms,
                       COALESCE(SUM(records_valid), 0) AS valid_records, COALESCE(SUM(records_rejected), 0) AS rejected_records,
                       COALESCE(SUM(sla_breached), 0) AS sla_breached_runs
                FROM batch_run {run_where}""",
            run_params,
        ) or {}
        dlq_pending = int(self._scalar("SELECT COUNT(*) AS c FROM dlq_message WHERE status = 'PENDING'", default=0))
        dlq_replayed = int(self._scalar("SELECT COUNT(*) AS c FROM dlq_message WHERE status = 'REPLAYED'", default=0))
        alerts_total = int(self._scalar("SELECT COUNT(*) AS c FROM alert", default=0))
        alerts_unack = int(self._scalar("SELECT COUNT(*) AS c FROM alert WHERE acknowledged = 0", default=0))
        anomalies = int(
            self._scalar(
                "SELECT COUNT(*) AS c FROM validation_issue WHERE rule IN ('CHANGE_RATE_OUTLIER', 'ZSCORE_OUTLIER') AND severity = 'ERROR'",
                default=0,
            )
        )
        return {
            "total_runs": total_runs,
            "success_runs": success_runs,
            "status_counts": status_counts,
            "success_rate": round(success_runs / total_runs, 4) if total_runs else 1.0,
            "avg_duration_ms": int(round(float(agg.get("avg_duration_ms") or 0))),
            "max_duration_ms": int(agg.get("max_duration_ms") or 0),
            "sla_breached_runs": int(agg.get("sla_breached_runs") or 0),
            "valid_records": int(agg.get("valid_records") or 0),
            "rejected_records": int(agg.get("rejected_records") or 0),
            "dlq_pending": dlq_pending,
            "dlq_replayed": dlq_replayed,
            "alerts_total": alerts_total,
            "alerts_unacknowledged": alerts_unack,
            "anomalies_detected": anomalies,
        }
