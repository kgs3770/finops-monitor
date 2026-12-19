"""표준 라이브러리 http.server 기반 운영 API + 웹 대시보드 서버.

제공 엔드포인트
- GET  /                 실시간 운영 모니터링 대시보드(HTML)
- GET  /health           헬스체크
- GET  /metrics          Prometheus 텍스트 exposition
- GET  /api/runs         배치 실행 이력 목록 (?limit=)
- GET  /api/runs/<id>    실행 상세(검증 이슈·알림 포함)
- GET  /api/dlq          DLQ 목록 (?status=PENDING|REPLAYED|DISCARDED|all)
- POST /api/dlq/replay   DLQ 재처리 ({"id": 1} 또는 {"all": true})
- GET  /api/alerts       알림 목록 (?unack=1)
- POST /api/alerts/ack   알림 확인 처리 ({"id": 1} 또는 {"all": true})
- GET  /api/summary      대시보드용 요약(KPI·시계열·실행·알림·DLQ)
"""

from __future__ import annotations

import json
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from .config import DEFAULT_JOB_NAME, AppConfig, iso, parse_iso, utc_now
from .pipeline import MarketBatchPipeline
from .storage import Storage

DASHBOARD_HTML_PATH = Path(__file__).with_name("dashboard.html")


def _label_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


class _MonitorHandler(BaseHTTPRequestHandler):
    server_version = "finops-monitor/1.0"
    protocol_version = "HTTP/1.1"

    # ------------------------------------------------------------------ 응답 헬퍼
    def _send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_json(self, payload: object, status: int = 200) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._send(status, body, "application/json; charset=utf-8")

    def _send_text(self, text: str, status: int = 200, content_type: str = "text/plain; charset=utf-8") -> None:
        self._send(status, text.encode("utf-8"), content_type)

    def _send_error_json(self, status: int, message: str) -> None:
        self._send_json({"error": message, "status": status}, status=status)

    def log_message(self, fmt: str, *args: object) -> None:  # noqa: A003
        if getattr(self.server, "verbose", False):
            super().log_message(fmt, *args)

    # ------------------------------------------------------------------ 공통
    @property
    def storage_url(self) -> str:
        return self.server.storage_url  # type: ignore[attr-defined]

    @property
    def job_name(self) -> str:
        return self.server.job_name  # type: ignore[attr-defined]

    @property
    def clock(self):
        return self.server.clock  # type: ignore[attr-defined]

    def _read_json_body(self) -> dict | None:
        try:
            length = int(self.headers.get("Content-Length") or "0")
        except ValueError:
            return None
        if length <= 0 or length > 1_000_000:
            return {}
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        return data if isinstance(data, dict) else None

    def _pipeline(self, storage: Storage) -> MarketBatchPipeline:
        cfg = AppConfig(db_url=self.storage_url, job_name=self.job_name)
        return MarketBatchPipeline(storage, cfg, clock=self.clock)

    # ------------------------------------------------------------------ GET
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        try:
            if path in ("/", "/index.html"):
                self._handle_dashboard()
            elif path == "/health":
                self._handle_health()
            elif path == "/metrics":
                self._handle_metrics()
            elif path == "/api/runs":
                self._handle_runs(query)
            elif re.fullmatch(r"/api/runs/[A-Za-z0-9_.\-]+", path):
                run_id = path.rsplit("/", 1)[-1]
                self._handle_run_detail(run_id)
            elif path == "/api/dlq":
                self._handle_dlq(query)
            elif path == "/api/alerts":
                self._handle_alerts(query)
            elif path == "/api/summary":
                self._handle_summary()
            else:
                self._send_error_json(404, f"알 수 없는 경로입니다: {path}")
        except Exception as exc:  # noqa: BLE001 - API 서버는 예외를 500 JSON으로 반환
            self._send_error_json(500, f"{type(exc).__name__}: {exc}")

    def _handle_dashboard(self) -> None:
        html = DASHBOARD_HTML_PATH.read_text(encoding="utf-8")
        self._send_text(html, content_type="text/html; charset=utf-8")

    def _handle_health(self) -> None:
        with Storage(self.storage_url) as st:
            try:
                st._query("SELECT 1 AS ok")  # noqa: SLF001
                db_ok = True
            except Exception:  # noqa: BLE001
                db_ok = False
            latest = st.latest_run(self.job_name) if db_ok else None
            kpis = st.kpis(self.job_name) if db_ok else {}
        healthy = db_ok and (
            latest is None
            or (latest["status"] in ("SUCCESS", "RECOVERED", "PARTIAL") and kpis.get("dlq_pending", 0) == 0)
        )
        if not db_ok:
            self._send_json({"status": "error", "db": "error", "time": iso(utc_now())}, status=503)
            return
        payload = {
            "status": "ok" if healthy else "degraded",
            "db": "ok",
            "job_name": self.job_name,
            "time": iso(utc_now()),
            "uptime_s": round(time.monotonic() - getattr(self.server, "started_mono", time.monotonic()), 1),
            "latest_run": (
                {
                    "run_id": latest["run_id"],
                    "status": latest["status"],
                    "finished_at": latest["finished_at"],
                    "duration_ms": latest["duration_ms"],
                    "sla_breached": latest["sla_breached"],
                }
                if latest
                else None
            ),
            "dlq_pending": kpis.get("dlq_pending", 0),
            "alerts_unacknowledged": kpis.get("alerts_unacknowledged", 0),
        }
        self._send_json(payload, status=200)

    def _handle_metrics(self) -> None:
        with Storage(self.storage_url) as st:
            kpis = st.kpis(self.job_name)
            latest = st.latest_run(self.job_name)
            policy = st.get_policy(self.job_name)
            last_valid = st.latest_valid_observed_at(self.job_name)
        job = _label_value(self.job_name)
        lines: list[str] = []

        def metric(name: str, help_text: str, mtype: str, samples: list[tuple[str, str | float]]) -> None:
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} {mtype}")
            for labels, value in samples:
                lines.append(f"{name}{labels} {value}")

        counts = kpis["status_counts"]
        metric(
            "finops_batch_runs_total",
            "배치 실행 횟수(상태별).",
            "counter",
            [(f'{{job="{job}",status="{s}"}}', counts.get(s, 0)) for s in ("SUCCESS", "RECOVERED", "PARTIAL", "FAILED")],
        )
        metric(
            "finops_records_valid_total",
            "유효 판정된 시세 레코드 누적 건수.",
            "counter",
            [(f'{{job="{job}"}}', kpis["valid_records"])],
        )
        metric(
            "finops_records_rejected_total",
            "검증 실패·누락으로 제외된 레코드 누적 건수.",
            "counter",
            [(f'{{job="{job}"}}', kpis["rejected_records"])],
        )
        metric(
            "finops_sla_breached_runs_total",
            "SLA를 초과한 배치 실행 누적 건수.",
            "counter",
            [(f'{{job="{job}"}}', kpis["sla_breached_runs"])],
        )
        metric(
            "finops_anomalies_detected_total",
            "이상치(Z-score/변동률) 탐지 누적 건수.",
            "counter",
            [(f'{{job="{job}"}}', kpis["anomalies_detected"])],
        )
        metric(
            "finops_dlq_pending",
            "재처리 대기 중인 DLQ 항목 수.",
            "gauge",
            [(f'{{job="{job}"}}', kpis["dlq_pending"])],
        )
        metric(
            "finops_dlq_replayed_total",
            "재처리 완료된 DLQ 항목 누적 건수.",
            "counter",
            [(f'{{job="{job}"}}', kpis["dlq_replayed"])],
        )
        metric(
            "finops_alerts_unacknowledged",
            "미확인 알림 수.",
            "gauge",
            [(f'{{job="{job}"}}', kpis["alerts_unacknowledged"])],
        )
        metric(
            "finops_average_run_duration_ms",
            "평균 배치 처리시간(ms).",
            "gauge",
            [(f'{{job="{job}"}}', kpis["avg_duration_ms"])],
        )
        if latest:
            metric(
                "finops_last_run_duration_ms",
                "최근 배치 처리시간(ms).",
                "gauge",
                [(f'{{job="{job}"}}', latest["duration_ms"])],
            )
            metric(
                "finops_last_run_attempts",
                "최근 배치 시도 횟수.",
                "gauge",
                [(f'{{job="{job}"}}', latest["attempt_count"])],
            )
            metric(
                "finops_last_run_timestamp_seconds",
                "최근 배치 완료 시각(Unix epoch seconds).",
                "gauge",
                [(f'{{job="{job}"}}', round(parse_iso(latest["finished_at"]).timestamp(), 3))],
            )
            metric(
                "finops_last_run_info",
                "최근 배치 상태 정보(값 1).",
                "gauge",
                [(f'{{job="{job}",status="{latest["status"]}",run_id="{_label_value(latest["run_id"])}"}}', 1)],
            )
        if last_valid:
            metric(
                "finops_last_valid_data_timestamp_seconds",
                "최신 유효 데이터 관측 시각(Unix epoch seconds).",
                "gauge",
                [(f'{{job="{job}"}}', round(parse_iso(last_valid).timestamp(), 3))],
            )
            lag_s = max((self.clock() - parse_iso(last_valid)).total_seconds(), 0.0)
            metric(
                "finops_data_lag_seconds",
                "최신 유효 데이터 지연 시간(초).",
                "gauge",
                [(f'{{job="{job}"}}', round(lag_s, 1))],
            )
        if policy:
            metric(
                "finops_sla_policy_max_duration_ms",
                "SLA 최대 처리시간 기준(ms).",
                "gauge",
                [(f'{{job="{job}"}}', policy.max_duration_ms)],
            )
            metric(
                "finops_sla_policy_max_data_lag_s",
                "SLA 최대 데이터 지연 기준(초).",
                "gauge",
                [(f'{{job="{job}"}}', policy.max_data_lag_s)],
            )
            metric(
                "finops_sla_policy_max_rejected_ratio",
                "SLA 최대 제외 비율 기준.",
                "gauge",
                [(f'{{job="{job}"}}', policy.max_rejected_ratio)],
            )
        self._send_text("\n".join(lines) + "\n", content_type="text/plain; version=0.0.4; charset=utf-8")

    def _handle_runs(self, query: dict) -> None:
        limit = self._int_param(query, "limit", 20, 1, 200)
        with Storage(self.storage_url) as st:
            runs = st.list_runs(limit=limit, job_name=self.job_name)
        self._send_json({"job_name": self.job_name, "count": len(runs), "runs": runs})

    def _handle_run_detail(self, run_id: str) -> None:
        with Storage(self.storage_url) as st:
            run = st.get_run(run_id)
            if run is None:
                self._send_error_json(404, f"실행 이력을 찾을 수 없습니다: {run_id}")
                return
            issues = st.list_issues(run_id)
            alerts = st.list_alerts(limit=100, run_id=run_id)
        self._send_json({"run": run, "issues": issues, "alerts": alerts})

    def _handle_dlq(self, query: dict) -> None:
        status = (query.get("status") or ["PENDING"])[0]
        limit = self._int_param(query, "limit", 50, 1, 200)
        with Storage(self.storage_url) as st:
            items = st.list_dlq(status=None if status == "all" else status, limit=limit)
        self._send_json({"status_filter": status, "count": len(items), "items": items})

    def _handle_alerts(self, query: dict) -> None:
        limit = self._int_param(query, "limit", 30, 1, 200)
        unack = (query.get("unack") or ["0"])[0] in ("1", "true", "yes")
        with Storage(self.storage_url) as st:
            alerts = st.list_alerts(limit=limit, unacknowledged_only=unack)
        self._send_json({"count": len(alerts), "alerts": alerts})

    def _handle_summary(self) -> None:
        with Storage(self.storage_url) as st:
            kpis = st.kpis(self.job_name)
            policy = st.get_policy(self.job_name)
            runs = st.list_runs(limit=15, job_name=self.job_name)
            alerts = st.list_alerts(limit=20)
            dlq_items = st.list_dlq(status=None, limit=30)
            series = st.tick_series(limit_per_symbol=40)
            symbols = st.symbol_meta()
            last_valid = st.latest_valid_observed_at(self.job_name)
        now = self.clock()
        payload = {
            "generated_at": iso(now),
            "job_name": self.job_name,
            "policy": policy.to_dict() if policy else None,
            "kpis": kpis,
            "latest_run": runs[0] if runs else None,
            "last_valid_observed_at": last_valid,
            "series": series,
            "symbols": symbols,
            "recent_runs": runs,
            "alerts": alerts,
            "dlq": dlq_items,
        }
        self._send_json(payload)

    @staticmethod
    def _int_param(query: dict, name: str, default: int, low: int, high: int) -> int:
        try:
            value = int((query.get(name) or [str(default)])[0])
        except ValueError:
            value = default
        return max(low, min(value, high))

    # ------------------------------------------------------------------ POST
    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        try:
            if path == "/api/dlq/replay":
                self._handle_dlq_replay()
            elif path == "/api/alerts/ack":
                self._handle_alerts_ack()
            else:
                self._send_error_json(404, f"알 수 없는 경로입니다: {path}")
        except LookupError as exc:
            self._send_error_json(404, str(exc))
        except Exception as exc:  # noqa: BLE001
            self._send_error_json(500, f"{type(exc).__name__}: {exc}")

    def _handle_dlq_replay(self) -> None:
        body = self._read_json_body()
        if body is None:
            self._send_error_json(400, "JSON 본문이 필요합니다.")
            return
        with Storage(self.storage_url) as st:
            pipeline = self._pipeline(st)
            try:
                if body.get("all"):
                    outcomes = pipeline.replay_dlq(replay_all=True)
                elif "id" in body:
                    outcomes = pipeline.replay_dlq(dlq_id=int(body["id"]))
                else:
                    self._send_error_json(400, '{"id": <int>} 또는 {"all": true}가 필요합니다.')
                    return
            except (ValueError, LookupError) as exc:
                self._send_error_json(400, str(exc))
                return
        self._send_json({"count": len(outcomes), "outcomes": [o.to_dict() for o in outcomes]})

    def _handle_alerts_ack(self) -> None:
        body = self._read_json_body()
        if body is None:
            self._send_error_json(400, "JSON 본문이 필요합니다.")
            return
        with Storage(self.storage_url) as st:
            if body.get("all"):
                count = st.ack_all_alerts()
                self._send_json({"acknowledged": count})
                return
            if "id" not in body:
                self._send_error_json(400, '{"id": <int>} 또는 {"all": true}가 필요합니다.')
                return
            ok = st.ack_alert(int(body["id"]))
            if not ok:
                self._send_error_json(404, f"알림을 찾을 수 없습니다: id={body['id']}")
                return
        self._send_json({"acknowledged": 1, "id": int(body["id"])})

    def do_HEAD(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path.rstrip("/") in ("/health", "/metrics", "/"):
            self.do_GET()
        else:
            self._send_error_json(404, "not found")


def create_server(
    storage_url: str,
    host: str = "127.0.0.1",
    port: int = 8080,
    *,
    job_name: str = DEFAULT_JOB_NAME,
    clock=utc_now,
    verbose: bool = False,
) -> ThreadingHTTPServer:
    """Monitoring HTTP 서버를 생성한다(바인딩만 하고 serve_forever는 호출자가 실행)."""
    with Storage(storage_url) as st:
        st.init_schema()
        st.seed_default_policy(job_name)
    httpd = ThreadingHTTPServer((host, port), _MonitorHandler)
    httpd.daemon_threads = True
    httpd.storage_url = storage_url  # type: ignore[attr-defined]
    httpd.job_name = job_name  # type: ignore[attr-defined]
    httpd.clock = clock  # type: ignore[attr-defined]
    httpd.verbose = verbose  # type: ignore[attr-defined]
    httpd.started_mono = time.monotonic()  # type: ignore[attr-defined]
    return httpd


def serve(
    storage_url: str,
    host: str = "127.0.0.1",
    port: int = 8080,
    *,
    job_name: str = DEFAULT_JOB_NAME,
    verbose: bool = False,
) -> None:
    """대시보드/API 서버를 포그라운드로 실행한다(Ctrl+C로 종료)."""
    httpd = create_server(storage_url, host, port, job_name=job_name, verbose=verbose)
    actual_port = httpd.server_address[1]
    print(f"finops-monitor 대시보드: http://{host}:{actual_port}/", flush=True)
    print("  API: /health  /metrics  /api/runs  /api/dlq  /api/alerts  /api/summary", flush=True)
    print(f"  DB: {storage_url}  job={job_name}", flush=True)
    print("  (종료: Ctrl+C)", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\n서버를 종료합니다.", flush=True)
    finally:
        httpd.shutdown()
        httpd.server_close()
