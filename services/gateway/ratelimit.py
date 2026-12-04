"""Rate limiting per client, in a fixed one-minute window kept in Redis.

Counter key: rl:{scope}:{subject}:{minute}. INCR counts the request and EXPIRE
drops the counter after the window, so Redis never accumulates old keys.
All gateway replicas share the same counters through Redis.

If Redis is unavailable the request is allowed (fail open): rate limiting
protects capacity, and refusing every request because the limiter is down would
turn a Redis outage into a full outage. The same availability choice as the
prediction cache.
"""

import logging
import time

import redis.asyncio as redis

import settings

log = logging.getLogger("gateway.ratelimit")


class RateLimiter:
    def __init__(self, client: redis.Redis | None) -> None:
        self._client = client

    async def allow(self, scope: str, subject: str, limit: int) -> tuple[bool, int]:
        """Return (allowed, seconds until the window resets)."""
        now = time.time()
        window = int(now // 60)
        retry_after = 60 - int(now % 60)
        if self._client is None:
            return True, retry_after
        key = f"rl:{scope}:{subject}:{window}"
        try:
            async with self._client.pipeline(transaction=True) as pipe:
                count, _ = await pipe.incr(key).expire(key, 60).execute()
        except redis.RedisError as error:
            log.warning("rate limiter unavailable (%s); allowing request", type(error).__name__)
            return True, retry_after
        return count <= limit, retry_after


def build_limiter() -> RateLimiter:
    if not settings.REDIS_URL:
        return RateLimiter(None)
    client = redis.Redis.from_url(
        settings.REDIS_URL,
        socket_connect_timeout=settings.REDIS_TIMEOUT_SECONDS,
        socket_timeout=settings.REDIS_TIMEOUT_SECONDS,
    )
    return RateLimiter(client)
