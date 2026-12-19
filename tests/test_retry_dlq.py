import random

import pytest

from finops_monitor.collector import NonRetryableCollectionError, TransientCollectionError
from finops_monitor.retry_dlq import (
    DLQ_PENDING,
    DLQ_REPLAYED,
    DlqService,
    RetryPolicy,
    execute_with_retry,
)


def test_retry_policy_upper_bound_is_exponential_and_capped():
    policy = RetryPolicy(max_attempts=6, base_delay_s=0.2, max_delay_s=1.0, multiplier=2.0)
    assert policy.upper_bound(1) == pytest.approx(0.2)
    assert policy.upper_bound(2) == pytest.approx(0.4)
    assert policy.upper_bound(3) == pytest.approx(0.8)
    assert policy.upper_bound(4) == pytest.approx(1.0)
    assert policy.upper_bound(10) == pytest.approx(1.0)


def test_retry_policy_full_jitter_within_bounds_and_grows():
    policy = RetryPolicy(max_attempts=5, base_delay_s=0.2, max_delay_s=5.0, multiplier=2.0)
    rng = random.Random(7)
    samples_1 = [policy.delay_for(1, rng) for _ in range(400)]
    samples_3 = [policy.delay_for(3, rng) for _ in range(400)]
    assert all(0.0 <= d <= 0.2 for d in samples_1)
    assert all(0.0 <= d <= 0.8 for d in samples_3)
    assert max(samples_1) <= 0.2 and max(samples_3) > 0.5
    assert sum(samples_3) / len(samples_3) > sum(samples_1) / len(samples_1) * 2


def test_retry_policy_rejects_invalid_values():
    with pytest.raises(ValueError):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError):
        RetryPolicy(base_delay_s=-1)
    with pytest.raises(ValueError):
        RetryPolicy(base_delay_s=1.0, max_delay_s=0.5)
    with pytest.raises(ValueError):
        RetryPolicy(multiplier=0.5)


def test_execute_with_retry_succeeds_first_try():
    sleeps: list[float] = []
    res = execute_with_retry(lambda: "ok", RetryPolicy(max_attempts=3), sleep_fn=sleeps.append, rng=random.Random(1))
    assert res.ok is True
    assert res.value == "ok"
    assert res.attempts == 1
    assert res.errors == []
    assert res.delays_s == []
    assert sleeps == []


def test_execute_with_retry_recovers_after_transient_failures():
    sleeps: list[float] = []
    attempts = {"n": 0}
    retried: list[tuple[int, float, str]] = []

    def flaky():
        attempts["n"] += 1
        if attempts["n"] <= 2:
            raise TransientCollectionError(f"timeout #{attempts['n']}")
        return "recovered"

    res = execute_with_retry(
        flaky,
        RetryPolicy(max_attempts=4, base_delay_s=0.1, max_delay_s=1.0),
        sleep_fn=sleeps.append,
        rng=random.Random(2),
        on_retry=lambda a, d, e: retried.append((a, d, str(e))),
    )
    assert res.ok is True
    assert res.value == "recovered"
    assert res.attempts == 3
    assert len(res.errors) == 2
    assert len(res.delays_s) == 2
    assert sleeps == res.delays_s
    assert [r[0] for r in retried] == [1, 2]
    assert res.delays_s[0] <= 0.1 and res.delays_s[1] <= 0.2


def test_execute_with_retry_exhausts_attempts():
    sleeps: list[float] = []

    def always_fail():
        raise TransientCollectionError("upstream 503")

    res = execute_with_retry(
        always_fail,
        RetryPolicy(max_attempts=3, base_delay_s=0.05, max_delay_s=1.0),
        sleep_fn=sleeps.append,
        rng=random.Random(3),
    )
    assert res.ok is False
    assert res.attempts == 3
    assert len(res.errors) == 3
    assert len(res.delays_s) == 2
    assert len(sleeps) == 2
    assert res.non_retryable is False


def test_execute_with_retry_stops_immediately_on_non_retryable():
    sleeps: list[float] = []

    def bad_auth():
        raise NonRetryableCollectionError("401 unauthorized")

    res = execute_with_retry(
        bad_auth, RetryPolicy(max_attempts=4), sleep_fn=sleeps.append, rng=random.Random(4)
    )
    assert res.ok is False
    assert res.attempts == 1
    assert res.non_retryable is True
    assert res.delays_s == []
    assert sleeps == []


def test_dlq_enqueue_list_and_replay_success(storage):
    service = DlqService(storage)
    dlq_id = service.enqueue(
        run_id="run-1",
        job_name="market-data-eod",
        symbol=None,
        payload={"job_name": "market-data-eod", "cycle": 3, "source": "sim"},
        error="upstream 503",
        attempts=4,
        created_at="2026-12-20T06:00:00.000Z",
    )
    assert dlq_id >= 1
    pending = service.pending()
    assert len(pending) == 1
    assert pending[0]["status"] == DLQ_PENDING
    assert pending[0]["payload"] == {"job_name": "market-data-eod", "cycle": 3, "source": "sim"}
    assert pending[0]["error"] == "upstream 503"

    outcome = service.replay(dlq_id, lambda item: f"replay-of-{item['id']}", now_iso="2026-12-20T06:05:00.000Z")
    assert outcome.ok is True
    assert outcome.status == DLQ_REPLAYED
    assert outcome.new_run_id == f"replay-of-{dlq_id}"
    assert service.pending() == []
    item = storage.get_dlq(dlq_id)
    assert item["status"] == DLQ_REPLAYED
    assert item["replay_run_id"] == outcome.new_run_id
    assert item["replayed_at"] == "2026-12-20T06:05:00.000Z"

    again = service.replay(dlq_id, lambda item: "should-not-run", now_iso="2026-12-20T06:06:00.000Z")
    assert again.ok is False
    assert "이미 처리" in again.message


def test_dlq_replay_failure_keeps_pending_and_records_error(storage):
    service = DlqService(storage)
    dlq_id = service.enqueue(
        run_id="run-2",
        job_name="market-data-eod",
        symbol=None,
        payload={"source": "sim"},
        error="upstream 503",
        attempts=4,
        created_at="2026-12-20T06:00:00.000Z",
    )

    def boom(item):
        raise RuntimeError("still down")

    outcome = service.replay(dlq_id, boom, now_iso="2026-12-20T06:05:00.000Z")
    assert outcome.ok is False
    assert outcome.status == DLQ_PENDING
    item = storage.get_dlq(dlq_id)
    assert item["status"] == DLQ_PENDING
    assert "still down" in item["last_error"]
    assert "RuntimeError" in outcome.error
    assert len(service.pending()) == 1

    ok = service.replay(dlq_id, lambda item: "run-recovered", now_iso="2026-12-20T06:07:00.000Z")
    assert ok.ok is True
    assert storage.get_dlq(dlq_id)["replay_run_id"] == "run-recovered"


def test_dlq_replay_missing_id_raises(storage):
    service = DlqService(storage)
    with pytest.raises(LookupError):
        service.replay(999, lambda item: "x", now_iso="2026-12-20T06:05:00.000Z")


def test_dlq_discard(storage):
    service = DlqService(storage)
    dlq_id = service.enqueue(
        run_id="run-3",
        job_name="market-data-eod",
        symbol=None,
        payload={},
        error="bad payload",
        attempts=1,
        created_at="2026-12-20T06:00:00.000Z",
    )
    storage.discard_dlq(dlq_id)
    assert storage.get_dlq(dlq_id)["status"] == "DISCARDED"
    assert service.pending() == []
