"""Tests of the circuit breaker and of the retry policy (resilience.py)."""

import asyncio

import httpx
import pytest

import resilience
from resilience import CLOSED, HALF_OPEN, OPEN, CircuitBreaker, CircuitOpen


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def breaker(clock):
    return CircuitBreaker("test", failure_threshold=3, reset_seconds=10, clock=clock)


def fail(breaker, times):
    for _ in range(times):
        breaker.before_call()
        breaker.record_failure()


# ---- circuit breaker states ------------------------------------------------------

def test_opens_after_consecutive_failures(breaker):
    fail(breaker, 2)
    assert breaker.state == CLOSED
    fail(breaker, 1)
    assert breaker.state == OPEN
    with pytest.raises(CircuitOpen) as raised:
        breaker.before_call()
    assert raised.value.retry_after == 10


def test_a_success_resets_the_failure_count(breaker):
    fail(breaker, 2)
    breaker.before_call()
    breaker.record_success()
    fail(breaker, 2)
    assert breaker.state == CLOSED


def test_half_open_after_the_reset_time_lets_one_trial_through(breaker, clock):
    fail(breaker, 3)
    clock.now += 10
    assert breaker.state == HALF_OPEN
    breaker.before_call()  # the trial call
    with pytest.raises(CircuitOpen):
        breaker.before_call()  # a second call while the trial is in flight


def test_successful_trial_closes_the_circuit(breaker, clock):
    fail(breaker, 3)
    clock.now += 10
    breaker.before_call()
    breaker.record_success()
    assert breaker.state == CLOSED
    breaker.before_call()  # calls flow again


def test_failed_trial_opens_the_circuit_again(breaker, clock):
    fail(breaker, 3)
    clock.now += 10
    breaker.before_call()
    breaker.record_failure()
    assert breaker.state == OPEN
    clock.now += 9
    assert breaker.state == OPEN  # a full new reset period


def test_cancelled_trial_frees_the_slot(breaker, clock):
    fail(breaker, 3)
    clock.now += 10
    breaker.before_call()
    breaker.release()
    breaker.before_call()  # another trial is allowed


# ---- retry policy -----------------------------------------------------------------

def run_call(handler, *, idempotent, breaker=None, max_attempts=3):
    breaker = breaker or CircuitBreaker("test", failure_threshold=10, reset_seconds=10)
    calls = []

    def counting(request):
        calls.append(request)
        return handler(len(calls))

    async def go():
        async with httpx.AsyncClient(
            base_url="http://upstream", transport=httpx.MockTransport(counting)
        ) as client:
            return await resilience.call(
                breaker, client, "POST", "/x", idempotent=idempotent,
                max_attempts=max_attempts, backoff_base=0.001, backoff_cap=0.001,
            )

    return asyncio.run(go()), calls


def test_idempotent_call_is_retried_after_a_connection_error():
    def handler(n):
        if n == 1:
            raise httpx.ConnectError("pod gone")
        return httpx.Response(200, json={"ok": True})

    response, calls = run_call(handler, idempotent=True)
    assert response.status_code == 200
    assert len(calls) == 2


def test_idempotent_call_is_retried_after_a_5xx_until_attempts_run_out():
    response, calls = run_call(lambda n: httpx.Response(503), idempotent=True)
    assert response.status_code == 503
    assert len(calls) == 3


def test_non_idempotent_call_is_never_retried():
    response, calls = run_call(lambda n: httpx.Response(500), idempotent=False)
    assert response.status_code == 500
    assert len(calls) == 1


def test_read_timeout_is_not_retried():
    def handler(n):
        raise httpx.ReadTimeout("slow")

    with pytest.raises(httpx.ReadTimeout):
        run_call(handler, idempotent=True)


def test_4xx_is_not_retried_and_counts_as_success():
    breaker = CircuitBreaker("test", failure_threshold=1, reset_seconds=10)
    response, calls = run_call(lambda n: httpx.Response(422), idempotent=True, breaker=breaker)
    assert response.status_code == 422
    assert len(calls) == 1
    assert breaker.state == CLOSED


def test_retries_stop_as_soon_as_the_circuit_opens():
    breaker = CircuitBreaker("test", failure_threshold=2, reset_seconds=10)
    response, calls = run_call(
        lambda n: httpx.Response(503), idempotent=True, breaker=breaker, max_attempts=5
    )
    assert response.status_code == 503
    assert len(calls) == 2  # not 5
    assert breaker.state == OPEN
    with pytest.raises(CircuitOpen):
        run_call(lambda n: httpx.Response(200), idempotent=True, breaker=breaker)


def test_backoff_grows_and_is_capped():
    for retry, ceiling in [(0, 0.1), (1, 0.2), (2, 0.4), (5, 1.0)]:
        delay = resilience.backoff_delay(retry, base=0.1, cap=1.0)
        assert ceiling / 2 <= delay <= ceiling
