"""Batch worker: consumes items from batch.requests, asks the inference service
for a prediction and publishes the result to batch.results.

It is stateless (no database): results go back through the broker to the orders
service, which owns the prediction history. The small HTTP server only exposes
health checks and Prometheus metrics; the work arrives through RabbitMQ.
"""

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_client import make_asgi_app

import settings
from broker import EXCHANGE, REQUESTS_QUEUE, Broker
from processing import handle_request

logging.basicConfig(level=settings.LOG_LEVEL)
log = logging.getLogger("worker")


async def consume(broker: Broker, client: httpx.AsyncClient) -> None:
    """Forever: consume batch.requests; reconnect with backoff if needed.

    Up to PREFETCH_COUNT messages are processed concurrently: aio-pika runs
    each callback in its own task, and the broker never sends more than the
    prefetch count of unacknowledged messages to one consumer.
    """
    backoff = 1.0
    while True:
        try:
            connection = await broker.connection()
            channel = await connection.channel(publisher_confirms=True)
            await channel.set_qos(prefetch_count=settings.PREFETCH_COUNT)
            exchange = await channel.get_exchange(EXCHANGE, ensure=False)
            queue = await channel.get_queue(REQUESTS_QUEUE, ensure=False)

            async def on_message(message) -> None:
                try:
                    await handle_request(message, client, exchange)
                except Exception:
                    # Unexpected failure (e.g. the broker dropped while publishing
                    # the result): the message was not acked, so the broker will
                    # redeliver it. Never crash the consumer because of one message.
                    log.exception("unexpected error on %s", message.message_id)

            await queue.consume(on_message)
            log.info("consuming %s (prefetch %d)", REQUESTS_QUEUE, settings.PREFETCH_COUNT)
            backoff = 1.0
            # Block until the broker connection (or channel) goes away, then
            # loop: reconnect and consume again.
            await broker.wait_closed(connection, channel)
            log.warning("broker connection lost; reconnecting the consumer")
        except asyncio.CancelledError:
            raise
        except Exception as error:
            log.warning(
                "consumer stopped (%s); restarting in %.0fs", type(error).__name__, backoff
            )
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


@asynccontextmanager
async def lifespan(app: FastAPI):
    broker = Broker()
    client = httpx.AsyncClient(
        base_url=settings.INFERENCE_URL,
        timeout=httpx.Timeout(settings.INFERENCE_TIMEOUT_SECONDS),
    )
    consumer = asyncio.create_task(consume(broker, client), name="consumer")
    app.state.broker = broker
    try:
        yield
    finally:
        consumer.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await consumer
        await client.aclose()
        await broker.close()


app = FastAPI(title="worker", version="0.1.0", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


@app.get("/healthz")
async def healthz() -> dict:
    """Liveness: the process is up."""
    return {"status": "ok"}


@app.get("/readyz")
async def readyz() -> JSONResponse:
    """Readiness: connected to the broker (without it the worker has no work).
    The inference service is not checked here: its failures are handled per
    message with retries."""
    connected = app.state.broker.connected
    return JSONResponse(
        {"status": "ready" if connected else "not ready", "broker": "up" if connected else "down"},
        status_code=200 if connected else 503,
    )
