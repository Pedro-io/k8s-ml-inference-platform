"""Resilience of the calls from the gateway to internal services.

Three mechanisms, applied in this order to every upstream call:

1. Timeout: each attempt waits at most UPSTREAM_TIMEOUT_SECONDS (set on the
   httpx client). A slow service never holds a gateway worker forever.
2. Circuit breaker (one per upstream): after BREAKER_FAILURE_THRESHOLD
   consecutive failures the circuit OPENS and calls fail at once (503) for
   BREAKER_RESET_SECONDS. Then it is HALF-OPEN: a single trial call goes
   through; success closes the circuit, failure opens it again.
3. Retry with exponential backoff and jitter, only for idempotent requests
   (repeating them has the same effect as sending them once) and only for
   failures that are likely to be transient: the connection could not be made
   or was dropped, or the service answered 5xx. A read timeout is not retried:
   the time budget is already spent, and repeating a slow call adds load to a
   service that is already struggling.

The breaker state lives in each gateway replica's memory: replicas learn about
a failing service independently, within a few calls each. Sharing it (e.g. in
Redis) would add a network call to every request for little gain.
"""

import asyncio
import logging
import random
import time
from collections.abc import Callable

import httpx
from prometheus_client import Counter, Gauge

log = logging.getLogger("gateway.resilience")

CIRCUIT_STATE = Gauge(
    "gateway_circuit_state",
    "Circuit breaker state per upstream: 0 closed, 1 half-open, 2 open.",
    ["upstream"],
)
CIRCUIT_TRANSITIONS = Counter(
    "gateway_circuit_transitions_total",
    "Circuit breaker state changes, by upstream and new state.",
    ["upstream", "state"],
)
CIRCUIT_REJECTIONS = Counter(
    "gateway_circuit_rejections_total",
    "Calls refused at once because the circuit was open.",
    ["upstream"],
)
RETRIES = Counter(
    "gateway_retries_total", "Upstream calls retried after a transient failure.", ["upstream"]
)

CLOSED, HALF_OPEN, OPEN = "closed", "half_open", "open"
_STATE_VALUE = {CLOSED: 0, HALF_OPEN: 1, OPEN: 2}


class CircuitOpen(Exception):
    """The call was not made: the circuit is open."""

    def __init__(self, retry_after: float) -> None:
        super().__init__(f"circuit open, retry after {retry_after:.0f}s")
        self.retry_after = retry_after


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int,
        reset_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.name = name
        self._threshold = failure_threshold
        self._reset_seconds = reset_seconds
        self._clock = clock
        self._state = CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._trial_in_flight = False
        CIRCUIT_STATE.labels(upstream=name).set_function(lambda: _STATE_VALUE[self.state])

    @property
    def state(self) -> str:
        """Current state. OPEN becomes HALF-OPEN once the reset time has passed."""
        if self._state == OPEN and self._clock() >= self._opened_at + self._reset_seconds:
            self._move_to(HALF_OPEN)
        return self._state

    def before_call(self) -> None:
        """Raise CircuitOpen if the call must not be made now."""
        state = self.state
        if state == OPEN:
            remaining = self._opened_at + self._reset_seconds - self._clock()
            CIRCUIT_REJECTIONS.labels(upstream=self.name).inc()
            raise CircuitOpen(max(remaining, 1.0))
        if state == HALF_OPEN:
            if self._trial_in_flight:  # only one trial call at a time
                CIRCUIT_REJECTIONS.labels(upstream=self.name).inc()
                raise CircuitOpen(1.0)
            self._trial_in_flight = True

    def release(self) -> None:
        """The call ended without a verdict on the upstream (e.g. cancelled)."""
        self._trial_in_flight = False

    def record_success(self) -> None:
        self._trial_in_flight = False
        self._failures = 0
        if self._state != CLOSED:
            self._move_to(CLOSED)

    def record_failure(self) -> None:
        self._trial_in_flight = False
        if self._state == HALF_OPEN:
            self._open()
            return
        self._failures += 1
        if self._state == CLOSED and self._failures >= self._threshold:
            self._open()

    def _open(self) -> None:
        self._opened_at = self._clock()
        self._move_to(OPEN)

    def _move_to(self, state: str) -> None:
        log.warning("circuit %s: %s -> %s", self.name, self._state, state)
        self._state = state
        CIRCUIT_TRANSITIONS.labels(upstream=self.name, state=state).inc()


def backoff_delay(retry: int, base: float, cap: float) -> float:
    """Wait before retry number `retry` (0, 1, ...): ceiling base * 2^retry,
    capped; the actual wait is drawn between half the ceiling and the ceiling
    (jitter), so replicas that failed together do not retry together."""
    ceiling = min(cap, base * 2**retry)
    return random.uniform(ceiling / 2, ceiling)


def _retryable(error: Exception | None, response: httpx.Response | None) -> bool:
    if response is not None:
        return response.status_code >= 500
    # A read/write/pool timeout means the time budget is spent: do not retry.
    # A connect timeout means the request never reached the service: retry.
    if isinstance(error, httpx.TimeoutException):
        return isinstance(error, httpx.ConnectTimeout)
    return isinstance(error, httpx.TransportError)


async def call(
    breaker: CircuitBreaker,
    client: httpx.AsyncClient,
    method: str,
    path: str,
    *,
    idempotent: bool,
    max_attempts: int,
    backoff_base: float,
    backoff_cap: float,
    **request_kwargs,
) -> httpx.Response:
    """Call an upstream through its circuit breaker, retrying when allowed.

    Returns the last response (which may be a 5xx) or raises the last
    httpx.TransportError, or CircuitOpen when no call could be made.
    """
    attempts = max_attempts if idempotent else 1
    for attempt in range(attempts):
        breaker.before_call()  # raises CircuitOpen: never retried
        error, response = None, None
        try:
            response = await client.request(method, path, **request_kwargs)
        except httpx.TransportError as exc:
            error = exc
        except BaseException:
            # Cancelled (the client went away) or unexpected: free the
            # half-open trial slot without judging the upstream.
            breaker.release()
            raise
        if response is not None and response.status_code < 500:
            breaker.record_success()  # 2xx-4xx: the service is working
            return response
        breaker.record_failure()
        last_try = attempt == attempts - 1
        # Stop at once if this failure opened the circuit: waiting to retry
        # would only end in CircuitOpen.
        if last_try or breaker.state == OPEN or not _retryable(error, response):
            if response is not None:
                return response
            raise error
        RETRIES.labels(upstream=breaker.name).inc()
        delay = backoff_delay(attempt, backoff_base, backoff_cap)
        log.info(
            "%s %s failed (%s); retry %d/%d in %.2fs",
            breaker.name, path,
            type(error).__name__ if error else f"HTTP {response.status_code}",
            attempt + 1, attempts - 1, delay,
        )
        await asyncio.sleep(delay)
    raise AssertionError("unreachable")
