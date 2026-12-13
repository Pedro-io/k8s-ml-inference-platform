"""How the worker handles one batch item.

    batch.requests --> validate --> POST /predict (timeout, retry with backoff)
                   --> publish the result to batch.results (publisher confirm)
                   --> ack the request

Failure handling:
- invalid message, or input the inference service rejects (4xx): permanent,
  retrying cannot help -> reject without requeue -> dead-lettered to the DLQ.
- inference slow or down (timeout, connection error, 5xx): transient -> retry
  with exponential backoff and jitter; when attempts run out, give the message
  back to the queue (nack + requeue). After the queue's delivery limit it is
  dead-lettered instead of looping forever.

The request is acknowledged only after the broker confirms the result. A crash
in between redelivers the request: the item is processed again (a cache hit in
the inference service) and orders ignores the duplicate result.
"""

import asyncio
import json
import logging
import random
import uuid

import aio_pika
import httpx
from prometheus_client import Counter, Histogram
from pydantic import BaseModel, Field, ValidationError

import settings
from broker import EXCHANGE, RESULTS_QUEUE

log = logging.getLogger("worker")

MESSAGES = Counter(
    "worker_messages_total",
    "Batch items handled, by outcome (processed, invalid, rejected_by_inference, requeued).",
    ["outcome"],
)
INFERENCE_ATTEMPTS = Counter(
    "worker_inference_attempts_total",
    "Calls to the inference service, by result (ok, retryable_error, client_error).",
    ["result"],
)
# Create every labelled series at 0 when the process starts: a counter that only
# appears on its first increment hides that first jump from rate() and increase().
for _outcome in ("processed", "invalid", "rejected_by_inference", "requeued"):
    MESSAGES.labels(outcome=_outcome)
for _result in ("ok", "retryable_error", "client_error"):
    INFERENCE_ATTEMPTS.labels(result=_result)
INFERENCE_LATENCY = Histogram(
    "worker_inference_call_seconds", "Duration of one call to the inference service."
)


class BatchRequest(BaseModel):
    """Contract of a message in batch.requests (sent by orders)."""

    batch_id: uuid.UUID
    item_id: int = Field(ge=0)
    text: str = Field(min_length=1, max_length=5000)


class PermanentError(Exception):
    """The inference service rejected the input: retrying cannot help."""


class TransientError(Exception):
    """The inference service is slow or unavailable: worth retrying later."""


def backoff_delay(attempt: int) -> float:
    """Exponential backoff with jitter for retry number `attempt` (0, 1, 2...).

    The ceiling doubles each time (0.5 s, 1 s, 2 s, 4 s...) up to a cap; the
    actual wait is drawn between half the ceiling and the ceiling, so workers
    that failed together do not all retry at the same instant.
    """
    ceiling = min(settings.RETRY_MAX_SECONDS, settings.RETRY_BASE_SECONDS * 2**attempt)
    return random.uniform(ceiling / 2, ceiling)


async def call_inference(client: httpx.AsyncClient, text: str) -> dict:
    """One call to POST /predict, classified as success, permanent or transient."""
    try:
        with INFERENCE_LATENCY.time():
            response = await client.post("/predict", json={"text": text})
    except httpx.TransportError as error:  # timeout, connection refused, DNS...
        INFERENCE_ATTEMPTS.labels(result="retryable_error").inc()
        raise TransientError(type(error).__name__) from error
    if response.status_code >= 500:
        INFERENCE_ATTEMPTS.labels(result="retryable_error").inc()
        raise TransientError(f"HTTP {response.status_code}")
    if response.status_code >= 400:
        INFERENCE_ATTEMPTS.labels(result="client_error").inc()
        raise PermanentError(f"HTTP {response.status_code}")
    INFERENCE_ATTEMPTS.labels(result="ok").inc()
    return response.json()


async def predict_with_retry(client: httpx.AsyncClient, text: str) -> dict:
    """Call the inference service, retrying transient failures with backoff."""
    for attempt in range(settings.INFERENCE_MAX_ATTEMPTS):
        try:
            return await call_inference(client, text)
        except TransientError as error:
            if attempt == settings.INFERENCE_MAX_ATTEMPTS - 1:
                raise
            delay = backoff_delay(attempt)
            log.warning(
                "inference unavailable (%s); retry %d/%d in %.2fs",
                error, attempt + 1, settings.INFERENCE_MAX_ATTEMPTS - 1, delay,
            )
            await asyncio.sleep(delay)
    raise AssertionError("unreachable")


def build_result(request: BatchRequest, prediction: dict) -> bytes:
    return json.dumps(
        {
            "batch_id": str(request.batch_id),
            "item_id": request.item_id,
            "label": prediction["label"],
            "score": prediction["score"],
            "model_version": prediction["model_version"],
            "cached": prediction["cached"],
        }
    ).encode()


async def handle_request(message, client: httpx.AsyncClient, exchange) -> str:
    """Process one message from batch.requests. Returns the outcome."""
    try:
        request = BatchRequest.model_validate_json(message.body)
    except ValidationError:
        log.warning("invalid request %s sent to the DLQ", message.message_id)
        await message.reject(requeue=False)
        MESSAGES.labels(outcome="invalid").inc()
        return "invalid"

    try:
        prediction = await predict_with_retry(client, request.text)
    except PermanentError as error:
        log.warning(
            "inference rejected item %s (%s); sent to the DLQ", message.message_id, error
        )
        await message.reject(requeue=False)
        MESSAGES.labels(outcome="rejected_by_inference").inc()
        return "rejected_by_inference"
    except TransientError as error:
        log.warning(
            "giving item %s back to the queue after %d attempts (%s)",
            message.message_id, settings.INFERENCE_MAX_ATTEMPTS, error,
        )
        await message.nack(requeue=True)
        MESSAGES.labels(outcome="requeued").inc()
        return "requeued"

    # Publish the result and wait for the broker's confirmation BEFORE acking
    # the request: if the worker dies in between, the request is redelivered.
    await exchange.publish(
        aio_pika.Message(
            build_result(request, prediction),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=message.message_id,
            type="batch.result",
        ),
        routing_key=RESULTS_QUEUE,
    )
    await message.ack()
    MESSAGES.labels(outcome="processed").inc()
    return "processed"
