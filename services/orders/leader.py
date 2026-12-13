"""Coordination between orders replicas: a lock with a lease in Redis.

Every replica runs the same periodic job (the hourly label aggregation), but
only the replica holding the lock executes it. The others keep trying to take
the lock, so one of them takes over when the leader dies.

- Acquire: SET lock:aggregator <token> NX PX <lease>. NX means only if nobody
  holds it; PX gives the lock an expiry (the lease). A leader that crashes or
  freezes stops renewing, the key expires and another replica takes over.
- Renew: every LOCK_RENEW_SECONDS the holder extends the lease, but only if the
  key still holds ITS token (compare and extend in one Lua script, atomic).
- Release: on shutdown the holder deletes the key, again only if it is still
  its own token, so a successor takes over at once instead of after the lease.
- Fencing token: each acquisition also gets a number that only grows. The
  database refuses writes carrying a number lower than the last one it saw
  (see db.aggregate_label_stats). A leader that froze past its lease and wakes
  up still believing it leads cannot overwrite the work of its successor.

  The number is max(last + 1, Redis clock in microseconds): it grows even if
  Redis restarts and loses the counter (it keeps no data on disk), because two
  acquisitions are always at least one lease apart in time.

Local safety margin: the holder considers itself leader only until
renewed_at + lease - margin on its own monotonic clock, so it stops before the
key can expire in Redis even if a renewal call hangs.
"""

import asyncio
import logging
import time
import uuid
from collections.abc import Awaitable, Callable

import redis.asyncio as redis
from prometheus_client import Counter, Gauge

log = logging.getLogger("orders.leader")

LEADER_ACTIVE = Gauge(
    "orders_leader_active", "1 while this replica holds the aggregator lock, else 0."
)
LEADER_FENCE = Gauge(
    "orders_leader_fence", "Fencing token of the current lease held by this replica."
)
LEADER_EVENTS = Counter(
    "orders_leader_events_total",
    "Lock events, by kind (acquired, lost, released, redis_error).",
    ["event"],
)
# Create every labelled series at 0 when the process starts: a counter that only
# appears on its first increment hides that first jump from rate() and increase().
for _event in ("acquired", "lost", "released", "redis_error"):
    LEADER_EVENTS.labels(event=_event)

# Atomic scripts: the check and the change happen in one step inside Redis, so
# no other replica can act between them.
ACQUIRE = """
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then
    local now = redis.call('TIME')
    local clock = tonumber(now[1]) * 1000000 + tonumber(now[2])
    local fence = math.max(tonumber(redis.call('GET', KEYS[2]) or '0') + 1, clock)
    redis.call('SET', KEYS[2], string.format('%d', fence))
    return string.format('%d', fence)
end
return false
"""
RENEW = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""
RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


class LeaseLock:
    def __init__(
        self,
        client: redis.Redis,
        name: str,
        holder: str,
        lease_seconds: float,
        safety_margin_seconds: float = 1.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = client
        self.key = f"lock:{name}"
        self.fence_key = f"lock:{name}:fence"
        self.holder = holder
        self._lease_ms = int(lease_seconds * 1000)
        self._lease = lease_seconds
        self._margin = safety_margin_seconds
        self._clock = clock
        self._token: str | None = None
        self._valid_until = 0.0
        self.fence: int | None = None

    @property
    def held(self) -> bool:
        return self._token is not None and self._clock() < self._valid_until

    async def acquire(self) -> bool:
        token = f"{self.holder}:{uuid.uuid4().hex}"
        started = self._clock()
        fence = await self._client.eval(
            ACQUIRE, 2, self.key, self.fence_key, token, self._lease_ms
        )
        if not fence:
            return False
        self._token = token
        self.fence = int(fence)
        self._valid_until = started + self._lease - self._margin
        return True

    async def renew(self) -> bool:
        if self._token is None:
            return False
        started = self._clock()
        renewed = await self._client.eval(RENEW, 1, self.key, self._token, self._lease_ms)
        if not renewed:
            self.drop()
            return False
        self._valid_until = started + self._lease - self._margin
        return True

    async def release(self) -> None:
        if self._token is not None:
            token = self._token
            self.drop()
            await self._client.eval(RELEASE, 1, self.key, token)
            LEADER_EVENTS.labels(event="released").inc()

    def drop(self) -> None:
        """Forget the lease locally (lost, expired or unknown)."""
        self._token = None
        self.fence = None
        self._valid_until = 0.0


class StaleLeader(Exception):
    """The database saw a newer fencing token: this replica is no longer leader."""


async def run_as_leader(
    lock: LeaseLock,
    job: Callable[[int], Awaitable[None]],
    interval_seconds: float,
    renew_seconds: float,
) -> None:
    """Forever: keep (or try to take) the lock; when leader, run `job(fence)`
    every `interval_seconds`. Never runs the job without a valid lease.

    If Redis is unreachable nobody can prove leadership, so the job pauses on
    every replica: running it twice would be worse than running it late.
    """
    next_run = 0.0
    while True:
        try:
            if lock.fence is not None:  # we had a lease: extend it
                if not await lock.renew():
                    LEADER_EVENTS.labels(event="lost").inc()
                    log.warning("%s lost the %s lease", lock.holder, lock.key)
            if not lock.held and await lock.acquire():
                LEADER_EVENTS.labels(event="acquired").inc()
                log.warning(
                    "%s is now the leader of %s (fencing token %d)",
                    lock.holder, lock.key, lock.fence,
                )
                next_run = 0.0  # run right away
        except redis.RedisError as error:
            if lock.fence is not None:
                log.warning("%s cannot reach Redis (%s): stepping down", lock.holder, type(error).__name__)
            lock.drop()
            LEADER_EVENTS.labels(event="redis_error").inc()
        LEADER_ACTIVE.set(1 if lock.held else 0)
        LEADER_FENCE.set(lock.fence or 0)

        if lock.held and time.monotonic() >= next_run:
            next_run = time.monotonic() + interval_seconds
            try:
                # Bounded by the renew period: the job never outlives the lease.
                await asyncio.wait_for(job(lock.fence), timeout=renew_seconds)
            except StaleLeader:
                log.warning("%s: a newer leader exists (fencing); stepping down", lock.holder)
                lock.drop()
                LEADER_ACTIVE.set(0)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("aggregation job failed; will retry next period")
        await asyncio.sleep(renew_seconds)
