"""Unit tests of the worker (no broker or inference service needed).

The inference service is replaced by httpx.MockTransport, so each test decides
exactly how it answers (success, 422, 503, timeout).
"""

import asyncio
import json
import uuid

import httpx

import processing
import settings

PREDICTION = {"label": "positive", "score": 0.9, "model_version": "mock-1.0.0", "cached": False}


def request_body(**overrides) -> bytes:
    body = {"batch_id": str(uuid.uuid4()), "item_id": 3, "text": "chegou rápido"}
    body.update(overrides)
    return json.dumps(body).encode()


class FakeMessage:
    def __init__(self, body: bytes):
        self.body = body
        self.message_id = "test"
        self.outcome = None

    async def ack(self):
        self.outcome = "ack"

    async def reject(self, requeue=False):
        self.outcome = "requeue" if requeue else "dead-letter"

    async def nack(self, requeue=True):
        self.outcome = "requeue" if requeue else "dead-letter"


class FakeExchange:
    def __init__(self):
        self.published = []

    async def publish(self, message, routing_key):
        self.published.append((routing_key, json.loads(message.body)))


def run(body: bytes, answer, monkeypatch, attempts: int = 3):
    """Handle one message against a fake inference service.

    `answer` is a function request -> httpx.Response (or raises an httpx error).
    Returns (outcome, message, exchange, number of inference calls).
    """
    calls = []

    def handler(request):
        calls.append(request)
        return answer(request)

    async def no_sleep(seconds):
        return None

    monkeypatch.setattr(processing.asyncio, "sleep", no_sleep)
    monkeypatch.setattr(settings, "INFERENCE_MAX_ATTEMPTS", attempts)

    async def go():
        client = httpx.AsyncClient(
            base_url="http://inference", transport=httpx.MockTransport(handler)
        )
        message, exchange = FakeMessage(body), FakeExchange()
        async with client:
            outcome = await processing.handle_request(message, client, exchange)
        return outcome, message, exchange

    outcome, message, exchange = asyncio.run(go())
    return outcome, message, exchange, len(calls)


def test_item_is_predicted_published_and_acked(monkeypatch):
    body = request_body()
    outcome, message, exchange, calls = run(
        body, lambda r: httpx.Response(200, json=PREDICTION), monkeypatch
    )

    assert outcome == "processed"
    assert message.outcome == "ack"
    [(routing_key, result)] = exchange.published
    assert routing_key == "batch.results"
    sent = json.loads(body)
    assert result["batch_id"] == sent["batch_id"] and result["item_id"] == 3
    assert result["label"] == "positive"


def test_invalid_message_goes_to_the_dlq_without_calling_inference(monkeypatch):
    outcome, message, exchange, calls = run(
        b"not json", lambda r: httpx.Response(200, json=PREDICTION), monkeypatch
    )
    assert (outcome, message.outcome, calls) == ("invalid", "dead-letter", 0)
    assert exchange.published == []


def test_input_rejected_by_inference_goes_to_the_dlq_without_retry(monkeypatch):
    outcome, message, _, calls = run(
        request_body(), lambda r: httpx.Response(422, json={}), monkeypatch
    )
    assert (outcome, message.outcome, calls) == ("rejected_by_inference", "dead-letter", 1)


def test_transient_failure_is_retried_then_succeeds(monkeypatch):
    answers = iter([httpx.Response(503), httpx.Response(503), httpx.Response(200, json=PREDICTION)])
    outcome, message, exchange, calls = run(
        request_body(), lambda r: next(answers), monkeypatch
    )
    assert (outcome, message.outcome, calls) == ("processed", "ack", 3)
    assert len(exchange.published) == 1


def test_inference_down_gives_the_message_back_to_the_queue(monkeypatch):
    def timeout(request):
        raise httpx.ConnectTimeout("timed out")

    outcome, message, exchange, calls = run(request_body(), timeout, monkeypatch, attempts=3)
    assert (outcome, message.outcome, calls) == ("requeued", "requeue", 3)
    assert exchange.published == []


def test_backoff_grows_and_is_capped(monkeypatch):
    monkeypatch.setattr(settings, "RETRY_BASE_SECONDS", 0.5)
    monkeypatch.setattr(settings, "RETRY_MAX_SECONDS", 8)
    for attempt, ceiling in [(0, 0.5), (1, 1), (2, 2), (3, 4), (4, 8), (10, 8)]:
        delay = processing.backoff_delay(attempt)
        assert ceiling / 2 <= delay <= ceiling
