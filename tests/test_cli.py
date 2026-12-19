import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"


def run_cli(tmp_path, *args):
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC)
    return subprocess.run(
        [sys.executable, "-m", "finops_monitor", *args],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )


def test_init_db_and_normal_batch(tmp_path):
    res = run_cli(tmp_path, "init-db", "--db", "cli.db")
    assert res.returncode == 0, res.stderr
    assert "스키마 초기화 완료" in res.stdout
    assert (tmp_path / "cli.db").exists()

    res = run_cli(tmp_path, "run-batch", "--db", "cli.db", "--scenario", "normal", "--seed", "7")
    assert res.returncode == 0, res.stderr
    assert "status=SUCCESS" in res.stdout
    assert "valid=8/8" in res.stdout
    assert "요약: 1건 실행" in res.stdout


def test_cli_transient_and_permanent_with_dlq_replay(tmp_path):
    res = run_cli(tmp_path, "run-batch", "--db", "cli.db", "--scenario", "transient", "--seed", "7")
    assert res.returncode == 0, res.stderr
    assert "status=RECOVERED" in res.stdout
    assert "재시도 2회" in res.stdout

    res = run_cli(tmp_path, "run-batch", "--db", "cli.db", "--scenario", "permanent", "--seed", "7")
    assert res.returncode == 1
    assert "status=FAILED" in res.stdout
    assert "DLQ #1" in res.stdout
    assert "PERMANENT_FAILURE" in res.stdout
    assert "최종 오류" in res.stdout

    res = run_cli(tmp_path, "replay-dlq", "--db", "cli.db", "--list")
    assert res.returncode == 0
    assert "PENDING" in res.stdout

    res = run_cli(tmp_path, "replay-dlq", "--db", "cli.db", "--all")
    assert res.returncode == 0, res.stderr
    assert "REPLAYED" in res.stdout
    assert "재처리 성공" in res.stdout

    res = run_cli(tmp_path, "replay-dlq", "--db", "cli.db", "--list")
    assert "REPLAYED" in res.stdout
    assert "PENDING" not in res.stdout

    res = run_cli(tmp_path, "replay-dlq", "--db", "cli.db", "--all")
    assert res.returncode == 0
    assert "재처리할 DLQ 항목이 없습니다" in res.stdout


def test_cli_delay_and_check_sla_exit_codes(tmp_path):
    run_cli(tmp_path, "init-db", "--db", "cli.db")
    res = run_cli(tmp_path, "run-batch", "--db", "cli.db", "--scenario", "delay", "--seed", "7")
    assert res.returncode == 0, res.stderr
    assert "status=SUCCESS" in res.stdout
    assert "SLA 초과" in res.stdout

    res = run_cli(tmp_path, "check-sla", "--db", "cli.db")
    assert res.returncode == 2
    assert "SLA_DURATION" in res.stdout
    assert "SLA 위반" in res.stdout

    # SLA 기준을 완화하면 최신 실행은 위반 아님으로 판정된다
    res = run_cli(tmp_path, "check-sla", "--db", "cli.db", "--max-duration-ms", "9000")
    assert res.returncode == 0, res.stdout + res.stderr
    assert "SLA 위반 없음" in res.stdout


def test_cli_check_sla_without_runs_reports_no_data(tmp_path):
    run_cli(tmp_path, "init-db", "--db", "cli.db")
    res = run_cli(tmp_path, "check-sla", "--db", "cli.db")
    assert res.returncode == 2
    assert "SLA_DATA_LAG" in res.stdout
    assert "유효 데이터가 아직 없습니다" in res.stdout


def test_cli_run_batch_json_output(tmp_path):
    res = run_cli(
        tmp_path, "run-batch", "--db", "cli.db", "--scenario", "chaos", "--cycles", "6", "--seed", "7", "--json"
    )
    assert res.returncode == 1  # chaos 6사이클 중 permanent 실패 포함
    payload = json.loads(res.stdout)
    assert payload["job_name"] == "market-data-eod"
    assert len(payload["results"]) == 6
    assert [r["status"] for r in payload["results"]] == ["SUCCESS", "RECOVERED", "PARTIAL", "PARTIAL", "SUCCESS", "FAILED"]
    assert payload["summary"]["status_counts"] == {"SUCCESS": 2, "RECOVERED": 1, "PARTIAL": 2, "FAILED": 1}
    assert payload["summary"]["dlq_pending"] == 1
    assert payload["summary"]["sla_breached_runs"] == 2

    res = run_cli(tmp_path, "replay-dlq", "--db", "cli.db", "--all")
    assert res.returncode == 0, res.stderr
    assert "재처리 성공" in res.stdout

    res = run_cli(tmp_path, "check-sla", "--db", "cli.db", "--json")
    report = json.loads(res.stdout)
    assert report["job_name"] == "market-data-eod"
    assert report["breached"] is False
    assert res.returncode == 0


def test_cli_replay_requires_target(tmp_path):
    run_cli(tmp_path, "init-db", "--db", "cli.db")
    res = run_cli(tmp_path, "replay-dlq", "--db", "cli.db")
    assert res.returncode == 2
    assert "--id" in res.stderr
