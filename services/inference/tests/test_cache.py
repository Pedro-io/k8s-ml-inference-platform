"""Tests for the prediction cache and the /predict and /readyz endpoints."""

import pytest
import redis
from fastapi.testclient import TestClient

import app as inference


class FakeRedis:
    """In-memory stand-in for redis.Redis (only what the service uses)."""

    def __init__(self):
        self.data = {}
        self.ttls = {}

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value, ex=None):
        self.data[key] = value
        self.ttls[key] = ex

    def ping(self):
        return True


class BrokenRedis:
    """Redis that is down: every call fails like a lost connection."""

    def __init__(self):
        self.calls = 0

    def _fail(self, *args, **kwargs):
        self.calls += 1
        raise redis.ConnectionError("connection refused")

    get = set = ping = _fail


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


@pytest.fixture
def client_with(monkeypatch):
    """Build a TestClient whose service uses the given Redis stand-in."""

    def build(redis_client, clock=None):
        cache = inference.PredictionCache(
            redis_client, "test-1", ttl_seconds=60, retry_after_seconds=5,
            clock=clock or FakeClock(),
        )
        monkeypatch.setattr(inference, "cache", cache)
        monkeypatch.setattr(inference, "CPU_WORK_MS", 0)
        return TestClient(inference.app), cache

    return build


def predict(client, text="o pedido chegou rápido"):
    response = client.post("/predict", json={"text": text})
    assert response.status_code == 200
    return response.json()


def test_second_identical_request_is_served_from_cache(client_with):
    fake = FakeRedis()
    client, _ = client_with(fake)

    first = predict(client)
    second = predict(client)

    assert first["cached"] is False
    assert second["cached"] is True
    assert (second["label"], second["score"]) == (first["label"], first["score"])


def test_cache_key_has_model_version_and_hash_not_the_text(client_with):
    fake = FakeRedis()
    client, cache = client_with(fake)

    predict(client, "texto do cliente")

    [key] = fake.data
    assert key == cache.key("texto do cliente")
    assert key.startswith("pred:test-1:")
    assert "texto do cliente" not in key
    assert fake.ttls[key] == 60


def test_keeps_answering_when_redis_is_down(client_with):
    broken = BrokenRedis()
    client, _ = client_with(broken)

    result = predict(client)

    assert result["cached"] is False
    assert result["label"] in inference.LABELS


def test_skips_redis_for_a_while_after_a_failure(client_with):
    broken = BrokenRedis()
    clock = FakeClock()
    client, _ = client_with(broken, clock)

    predict(client)
    calls_after_failure = broken.calls
    predict(client)  # within the retry window: Redis is not called again
    assert broken.calls == calls_after_failure

    clock.now += 6  # retry window (5 s) has passed: Redis is tried again
    predict(client)
    assert broken.calls > calls_after_failure


def test_readiness_stays_ready_when_cache_is_down(client_with):
    client, _ = client_with(BrokenRedis())

    response = client.get("/readyz")

    assert response.status_code == 200
    assert response.json()["status"] == "ready"
    assert response.json()["cache"] == "down"


def test_invalid_input_is_rejected(client_with):
    client, _ = client_with(FakeRedis())

    assert client.post("/predict", json={"text": ""}).status_code == 422
    assert client.post("/predict", json={}).status_code == 422
