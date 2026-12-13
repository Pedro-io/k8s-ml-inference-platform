"""Inference service: serves a deterministic mock model over HTTP.

Started from the SDCN integrative project starter kit. The mock model stands in
for a real one (scikit-learn, Hugging Face...); the grade is about serving it in
a distributed, scalable and reliable way, not about the model itself.

Predictions are cached in Redis (cache-aside). The cache is an optimization,
never a dependency: if Redis is down, the service keeps answering by computing
every prediction (graceful degradation).
"""

import hashlib
import json
import logging
import os
import time
from collections.abc import Callable

import redis
from fastapi import FastAPI
from prometheus_client import Counter, Histogram, make_asgi_app
from pydantic import BaseModel, Field

MODEL_VERSION = os.getenv("MODEL_VERSION", "mock-1.0.0")
# Synthetic CPU work per prediction, so that load actually moves the HPA.
CPU_WORK_MS = int(os.getenv("CPU_WORK_MS", "20"))
LABELS = ("negative", "neutral", "positive")

# Cache settings. An empty REDIS_URL disables the cache.
REDIS_URL = os.getenv("REDIS_URL", "")
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "3600"))
# Short timeouts: a slow or dead Redis must not slow every prediction down.
REDIS_TIMEOUT_SECONDS = float(os.getenv("REDIS_TIMEOUT_SECONDS", "0.2"))
# After a Redis failure, skip the cache for a while instead of paying the
# timeout on every request, then try again.
CACHE_RETRY_AFTER_SECONDS = float(os.getenv("CACHE_RETRY_AFTER_SECONDS", "5"))

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("inference")

PREDICTIONS = Counter(
    "predictions_total", "Predictions served, by label.", ["label"]
)
LATENCY = Histogram(
    "prediction_latency_seconds", "Time spent computing one prediction."
)
CACHE_LOOKUPS = Counter(
    "cache_lookups_total",
    "Cache lookups, by result (hit, miss, error, skipped).",
    ["result"],
)
# Create every labelled series at 0 when the process starts: a counter that only
# appears on its first increment hides that first jump from rate() and increase().
for _result in ("hit", "miss", "error", "skipped"):
    CACHE_LOOKUPS.labels(result=_result)


class PredictionCache:
    """Cache-aside storage for predictions, tolerant to Redis failures.

    Key: pred:{model_version}:{sha256(text)}. The model version in the key
    means a new model never serves results of an old one; hashing the text
    keeps client text out of Redis and gives fixed-size keys.
    Consistency: the model is deterministic, so a cached value is always the
    value the model would compute for that version; the TTL bounds memory use.
    """

    def __init__(
        self,
        client: redis.Redis | None,
        model_version: str,
        ttl_seconds: int,
        retry_after_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = client
        self._model_version = model_version
        self._ttl = ttl_seconds
        self._retry_after = retry_after_seconds
        self._clock = clock
        self._down_until = 0.0

    def key(self, text: str) -> str:
        digest = hashlib.sha256(text.encode()).hexdigest()
        return f"pred:{self._model_version}:{digest}"

    def _usable(self) -> bool:
        return self._client is not None and self._clock() >= self._down_until

    def _mark_down(self, operation: str, error: Exception) -> None:
        self._down_until = self._clock() + self._retry_after
        log.warning(
            "cache unavailable during %s (%s); skipping cache for %.0fs",
            operation, type(error).__name__, self._retry_after,
        )

    def get(self, text: str) -> tuple[str, float] | None:
        """Return (label, score) on a hit, None on a miss or failure."""
        if not self._usable():
            CACHE_LOOKUPS.labels(result="skipped").inc()
            return None
        try:
            raw = self._client.get(self.key(text))
        except redis.RedisError as error:
            self._mark_down("get", error)
            CACHE_LOOKUPS.labels(result="error").inc()
            return None
        if raw is None:
            CACHE_LOOKUPS.labels(result="miss").inc()
            return None
        try:
            value = json.loads(raw)
            hit = (str(value["label"]), float(value["score"]))
        except (ValueError, KeyError, TypeError):
            # Unreadable entry: treat as a miss; it will be overwritten.
            CACHE_LOOKUPS.labels(result="miss").inc()
            return None
        CACHE_LOOKUPS.labels(result="hit").inc()
        return hit

    def set(self, text: str, label: str, score: float) -> None:
        if not self._usable():
            return
        payload = json.dumps({"label": label, "score": score})
        try:
            self._client.set(self.key(text), payload, ex=self._ttl)
        except redis.RedisError as error:
            self._mark_down("set", error)

    def status(self) -> str:
        """'up', 'down' or 'disabled', for the readiness report."""
        if self._client is None:
            return "disabled"
        try:
            self._client.ping()
        except redis.RedisError:
            return "down"
        return "up"


def build_cache() -> PredictionCache:
    client = None
    if REDIS_URL:
        client = redis.Redis.from_url(
            REDIS_URL,
            socket_connect_timeout=REDIS_TIMEOUT_SECONDS,
            socket_timeout=REDIS_TIMEOUT_SECONDS,
        )
    return PredictionCache(
        client, MODEL_VERSION, CACHE_TTL_SECONDS, CACHE_RETRY_AFTER_SECONDS
    )


cache = build_cache()

app = FastAPI(title="inference", version=MODEL_VERSION)
app.mount("/metrics", make_asgi_app())


class PredictRequest(BaseModel):
    text: str = Field(min_length=1, max_length=5000)


class PredictResponse(BaseModel):
    label: str
    score: float
    model_version: str
    cached: bool


def burn_cpu(milliseconds: int) -> None:
    deadline = time.perf_counter() + milliseconds / 1000
    while time.perf_counter() < deadline:
        pass


def mock_model(text: str) -> tuple[str, float]:
    """Same input, same output: required to reason about caching."""
    digest = hashlib.sha256(text.encode()).digest()
    label = LABELS[digest[0] % len(LABELS)]
    score = round(0.5 + (digest[1] / 255) / 2, 4)
    return label, score


@app.post("/predict", response_model=PredictResponse)
def predict(request: PredictRequest) -> PredictResponse:
    hit = cache.get(request.text)
    if hit is not None:
        label, score = hit
        cached = True
    else:
        with LATENCY.time():
            burn_cpu(CPU_WORK_MS)
            label, score = mock_model(request.text)
        cache.set(request.text, label, score)
        cached = False
    PREDICTIONS.labels(label=label).inc()
    # TODO(Final): emit structured (JSON) logs and an OpenTelemetry span
    # correlated with the trace started at the gateway.
    log.info("prediction label=%s score=%s cached=%s", label, score, cached)
    return PredictResponse(
        label=label, score=score, model_version=MODEL_VERSION, cached=cached
    )


@app.get("/healthz")
def healthz() -> dict:
    """Liveness: the process is up."""
    return {"status": "ok"}


@app.get("/readyz")
def readyz() -> dict:
    """Readiness: able to serve traffic.

    The service has no required dependency: Redis is only an optimization.
    Reporting not-ready while Redis is down would remove every replica from
    the Service at once and turn a cache outage into a full outage, so the
    pod stays ready and only reports the cache state.
    """
    return {
        "status": "ready",
        "model_version": MODEL_VERSION,
        "cache": cache.status(),
    }
