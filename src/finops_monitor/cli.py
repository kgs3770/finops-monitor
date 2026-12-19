"""finops-monitor 명령줄 인터페이스.

명령: init-db / run-batch / check-sla / replay-dlq / serve
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import replace

from . import __version__
from .collector import SCENARIOS
from .config import (
    DEFAULT_DB_URL,
    DEFAULT_JOB_NAME,
    AppConfig,
    SlaPolicy,
    iso,
    normalize_db_url,
    utc_now,
)
from .pipeline import BatchResult, MarketBatchPipeline
from .server import serve
from .sla import check_sla
from .storage import Storage

EXIT_OK = 0
EXIT_RUNTIME_FAILURE = 1
EXIT_SLA_BREACH = 2


def _resolve_db(args: argparse.Namespace) -> str:
    raw = getattr(args, "db", None) or DEFAULT_DB_URL
    return normalize_db_url(raw)


def _resolve_job(args: argparse.Namespace) -> str:
    return getattr(args, "job", None) or DEFAULT_JOB_NAME


def _make_config(args: argparse.Namespace, db_url: str, job_name: str) -> AppConfig:
    overrides: dict[str, object] = {"db_url": db_url, "job_name": job_name}
    if getattr(args, "source", None):
        overrides["source"] = args.source
    if getattr(args, "seed", None) is not None:
        overrides["seed"] = args.seed
    return AppConfig.from_env(**overrides)


def _apply_policy_overrides(storage: Storage, job_name: str, args: argparse.Namespace) -> SlaPolicy:
    policy = storage.seed_default_policy(job_name)
    updates: dict[str, object] = {}
    if getattr(args, "max_duration_ms", None) is not None:
        updates["max_duration_ms"] = args.max_duration_ms
    if getattr(args, "max_data_lag_s", None) is not None:
        updates["max_data_lag_s"] = args.max_data_lag_s
    if getattr(args, "max_rejected_ratio", None) is not None:
        updates["max_rejected_ratio"] = args.max_rejected_ratio
    if updates:
        updates["updated_at"] = iso(utc_now())
        policy = replace(policy, **updates)
        storage.upsert_policy(policy)
        policy = storage.get_policy(job_name) or policy
    return policy


# ---------------------------------------------------------------------- init-db
def cmd_init_db(args: argparse.Namespace) -> int:
    db_url = _resolve_db(args)
    job = _resolve_job(args)
    with Storage(db_url) as st:
        st.init_schema()
        policy = st.seed_default_policy(job)
    print(f"스키마 초기화 완료 — DB: {db_url}  job={job}")
    print(
        f"기본 SLA 정책: 처리시간 ≤ {policy.max_duration_ms:,}ms, 데이터 지연 ≤ {policy.max_data_lag_s}s, "
        f"제외 비율 ≤ {policy.max_rejected_ratio:.0%}"
    )
    return EXIT_OK


# ---------------------------------------------------------------------- run-batch
def _cycle_line(index: int, res: BatchResult) -> str:
    base = (
        f"[{index:02d}] cycle={res.cycle:<3} scenario={res.effective_scenario:<9} status={res.status:<9} "
        f"attempts={res.attempts} fetched={res.records_fetched} valid={res.records_valid}/{res.records_expected} "
        f"rejected={res.records_rejected} duration={res.duration_ms:,}ms"
    )
    extras: list[str] = []
    if res.attempts > 1:
        extras.append(f"재시도 {res.attempts - 1}회")
    if res.sla_breached:
        extras.append("SLA 초과")
    if res.dlq_id is not None:
        extras.append(f"DLQ #{res.dlq_id}")
    if res.alerts:
        extras.append("알림 " + ",".join(str(a.get("alert_type")) for a in res.alerts))
    if extras:
        base += "  | " + " · ".join(extras)
    lines = [base]
    for ev in res.issues:
        if ev.severity == "ERROR":
            lines.append(f"       └ [{ev.severity}] {ev.rule} {ev.symbol}: {ev.message}")
    if res.status == "FAILED" and res.errors:
        lines.append(f"       └ 최종 오류: {res.errors[-1]}")
    return "\n".join(lines)


def cmd_run_batch(args: argparse.Namespace) -> int:
    db_url = _resolve_db(args)
    job = _resolve_job(args)
    cfg = _make_config(args, db_url, job)
    if args.cycles < 1:
        print("--cycles는 1 이상이어야 합니다.", file=sys.stderr)
        return EXIT_RUNTIME_FAILURE

    results: list[BatchResult] = []
    with Storage(db_url) as st:
        st.init_schema()
        st.seed_default_policy(job)
        _apply_policy_overrides(st, job, args)
        pipeline = MarketBatchPipeline(st, cfg)
        for i in range(args.cycles):
            cycle = (args.cycle + i) if args.cycle is not None else None
            res = pipeline.run_cycle(scenario=args.scenario, cycle=cycle, trigger="cli")
            results.append(res)
            if not args.json:
                print(_cycle_line(i + 1, res))
        kpis = st.kpis(job)
        policy = st.get_policy(job)
        latest_runs = st.list_runs(limit=args.cycles, job_name=job)

    counts = {"SUCCESS": 0, "RECOVERED": 0, "PARTIAL": 0, "FAILED": 0}
    for res in results:
        counts[res.status] = counts.get(res.status, 0) + 1
    new_alerts = sum(len(r.alerts) for r in results)
    sla_over = sum(1 for r in results if r.sla_breached)
    any_failed = counts["FAILED"] > 0

    if args.json:
        payload = {
            "job_name": job,
            "source": cfg.source,
            "scenario": args.scenario,
            "policy": policy.to_dict() if policy else None,
            "results": [r.to_dict() for r in results],
            "summary": {
                "runs": len(results),
                "status_counts": counts,
                "sla_breached_runs": sla_over,
                "new_alerts": new_alerts,
                "dlq_pending": kpis["dlq_pending"],
                "kpis": kpis,
            },
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        sla_txt = f"SLA ≤ {policy.max_duration_ms:,}ms" if policy else ""
        print("-" * 100)
        print(
            f"요약: {len(results)}건 실행 — SUCCESS {counts['SUCCESS']}, RECOVERED {counts['RECOVERED']}, "
            f"PARTIAL {counts['PARTIAL']}, FAILED {counts['FAILED']} | SLA 초과 {sla_over}건 | "
            f"신규 알림 {new_alerts}건 | DLQ 대기 {kpis['dlq_pending']}건  ({sla_txt})"
        )
        del latest_runs
    return EXIT_RUNTIME_FAILURE if any_failed else EXIT_OK


# ---------------------------------------------------------------------- check-sla
def cmd_check_sla(args: argparse.Namespace) -> int:
    db_url = _resolve_db(args)
    job = _resolve_job(args)
    with Storage(db_url) as st:
        st.init_schema()
        _apply_policy_overrides(st, job, args)
        report = check_sla(st, job, now=utc_now())

    if args.json:
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        return EXIT_SLA_BREACH if report.breached else EXIT_OK

    p = report.policy
    print(f"SLA 점검 — job={job}  기준: 처리시간 ≤ {p.max_duration_ms:,}ms, 데이터 지연 ≤ {p.max_data_lag_s}s, "
          f"제외 비율 ≤ {p.max_rejected_ratio:.1%}")
    latest = report.latest_run
    if latest:
        over_mark = " (SLA 초과)" if latest["sla_breached"] else ""
        print(
            f"최신 실행: {latest['run_id']}  status={latest['status']}  duration={latest['duration_ms']:,}ms  "
            f"valid={latest['records_valid']}/{latest['records_expected']}  finished={latest['finished_at']}{over_mark}"
        )
    else:
        print("최신 실행 이력이 없습니다.")
    if not report.findings:
        print("결과: SLA 위반 없음 — 정상")
        return EXIT_OK
    print(f"결과: SLA 위반 {len(report.findings)}건 (신규 알림 {len(report.created_alerts)}건)")
    newly = {a.get("alert_type") for a in report.created_alerts}
    for finding in report.findings:
        tag = "신규 알림 생성" if finding.alert_type in newly else "기존 알림 유지"
        print(f"  [{finding.severity}] {finding.alert_type} — {finding.message}  ({tag})")
    return EXIT_SLA_BREACH


# ---------------------------------------------------------------------- replay-dlq
def _print_dlq_table(items: list[dict]) -> None:
    if not items:
        print("DLQ 항목이 없습니다.")
        return
    print(f"{'ID':>4}  {'상태':<10} {'시도':>4}  {'생성 시각':<24} {'실행 ID':<34} 오류/결과")
    for item in items:
        detail = item.get("last_error") or item.get("error") or ""
        if item["status"] == "REPLAYED":
            detail = f"→ {item.get('replay_run_id')} ({item.get('replayed_at')})"
        print(
            f"{item['id']:>4}  {item['status']:<10} {item['attempts']:>4}  {str(item.get('created_at')):<24} "
            f"{str(item.get('run_id')):<34} {str(detail)[:90]}"
        )


def cmd_replay_dlq(args: argparse.Namespace) -> int:
    db_url = _resolve_db(args)
    job = _resolve_job(args)
    with Storage(db_url) as st:
        st.init_schema()
        st.seed_default_policy(job)
        if args.list:
            items = st.list_dlq(status=None if args.status == "all" else args.status, limit=100)
            _print_dlq_table(items)
            return EXIT_OK
        if args.id is None and not args.all:
            print("재처리하려면 --id <번호> 또는 --all 을 지정하세요. (목록: --list)", file=sys.stderr)
            return EXIT_SLA_BREACH
        cfg = _make_config(args, db_url, job)
        pipeline = MarketBatchPipeline(st, cfg)
        try:
            outcomes = pipeline.replay_dlq(dlq_id=args.id, replay_all=bool(args.all))
        except LookupError as exc:
            print(str(exc), file=sys.stderr)
            return EXIT_RUNTIME_FAILURE
        if not outcomes:
            print("재처리할 DLQ 항목이 없습니다. (PENDING 0건)")
            return EXIT_OK
        print(f"DLQ 재처리 결과: {len(outcomes)}건")
        failed = 0
        for outcome in outcomes:
            item = st.get_dlq(outcome.dlq_id) or {}
            cause = str(item.get("error") or "")[:100]
            mark = "OK" if outcome.ok else "FAIL"
            print(f"  [{mark}] dlq #{outcome.dlq_id} → {outcome.status}  {outcome.message}")
            if cause and not outcome.ok:
                print(f"         원인: {cause}")
            if not outcome.ok:
                failed += 1
        print(f"완료: 성공 {len(outcomes) - failed}건, 실패 {failed}건")
        return EXIT_RUNTIME_FAILURE if failed else EXIT_OK


# ---------------------------------------------------------------------- serve
def cmd_serve(args: argparse.Namespace) -> int:
    db_url = _resolve_db(args)
    job = _resolve_job(args)
    serve(db_url, host=args.host, port=args.port, job_name=job, verbose=args.verbose)
    return EXIT_OK


# ---------------------------------------------------------------------- parser
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="finops-monitor",
        description="금융 배치·시세 수집 파이프라인 장애 감지, DLQ 재처리, SLA 모니터링 도구",
    )
    parser.add_argument("--version", action="version", version=f"finops-monitor {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--db", default=None, help="DB URL 또는 SQLite 파일 경로 (기본: FINOPS_DB_URL 또는 sqlite:///finops_monitor.db)")
        sp.add_argument("--job", default=None, help=f"배치 작업명 (기본: {DEFAULT_JOB_NAME})")

    def add_policy_opts(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--max-duration-ms", type=int, default=None, help="SLA 최대 처리시간(ms) 덮어쓰기")
        sp.add_argument("--max-data-lag-s", type=int, default=None, help="SLA 최대 데이터 지연(초) 덮어쓰기")
        sp.add_argument("--max-rejected-ratio", type=float, default=None, help="SLA 최대 제외 비율(0~1) 덮어쓰기")

    sp = sub.add_parser("init-db", help="DB 스키마 생성 및 기본 SLA 정책 시딩")
    add_common(sp)
    sp.set_defaults(func=cmd_init_db)

    sp = sub.add_parser("run-batch", help="배치 수집 사이클 실행 (장애 시뮬레이션 지원)")
    add_common(sp)
    sp.add_argument("--source", choices=["sim", "live"], default=None, help="수집 소스: sim(기본, 모의) 또는 live(ECB 공개 API)")
    sp.add_argument("--scenario", choices=list(SCENARIOS), default="normal", help="장애 시나리오 (기본: normal)")
    sp.add_argument("--cycles", type=int, default=1, help="연속 실행할 사이클 수 (기본: 1)")
    sp.add_argument("--cycle", type=int, default=None, help="시작 사이클 번호 강제 지정 (미지정 시 DB의 다음 번호)")
    sp.add_argument("--seed", type=int, default=None, help="시뮬레이션 시드")
    add_policy_opts(sp)
    sp.add_argument("--json", action="store_true", help="결과를 JSON으로 출력")
    sp.set_defaults(func=cmd_run_batch)

    sp = sub.add_parser("check-sla", help="최신 실행과 데이터 지연에 대한 SLA 점검 (위반 시 종료코드 2)")
    add_common(sp)
    add_policy_opts(sp)
    sp.add_argument("--json", action="store_true", help="결과를 JSON으로 출력")
    sp.set_defaults(func=cmd_check_sla)

    sp = sub.add_parser("replay-dlq", help="DLQ 적재 건 재처리 또는 목록 조회")
    add_common(sp)
    sp.add_argument("--id", type=int, default=None, help="재처리할 DLQ 항목 ID")
    sp.add_argument("--all", action="store_true", help="PENDING 상태 DLQ 전체 재처리")
    sp.add_argument("--list", action="store_true", help="재처리 없이 DLQ 목록만 출력")
    sp.add_argument("--status", choices=["PENDING", "REPLAYED", "DISCARDED", "all"], default="all", help="--list 시 상태 필터 (기본: all)")
    sp.set_defaults(func=cmd_replay_dlq)

    sp = sub.add_parser("serve", help="운영 API 및 웹 대시보드 서버 실행")
    add_common(sp)
    sp.add_argument("--host", default="127.0.0.1", help="바인딩 호스트 (기본: 127.0.0.1)")
    sp.add_argument("--port", type=int, default=8080, help="포트 (기본: 8080)")
    sp.add_argument("--verbose", action="store_true", help="HTTP 액세스 로그 출력")
    sp.set_defaults(func=cmd_serve)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
