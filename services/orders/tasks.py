"""Background tasks of the orders service.

- relay_outbox: publishes stored batch items to the broker (transactional
  outbox). A batch is accepted even when RabbitMQ is down; its items wait in
  the database and are published when the broker is back.
- consume_results: stores the predictions the worker sends back. Redelivered
  results are ignored by the database primary key (idempotent consumer).
- aggregate_label_stats: hourly totals per label. Runs only in the replica that
  holds the lock (leader.run_as_leader), with the lease's fencing token.

Delivery semantics end to end: at-least-once. A crash after publishing and
before marking an item as published republishes it; duplicates are harmless
because every consumer is idempotent.
"""

import asyncio
import json
import logging
import uuid

import aio_pika
from prometheus_client import Counter
from psycopg import OperationalError
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field, ValidationError

import db
import settings
from broker import EXCHANGE, REQUESTS_QUEUE, RESULTS_QUEUE, Broker
from leader import StaleLeader

log = logging.getLogger("orders.tasks")

ITEMS_PUBLISHED = Counter(
    "orders_items_published_total", "Batch items published to the broker."
)
RESULTS_RECEIVED = Counter(
    "orders_results_total",
    "Results received from the broker, by outcome "
    "(stored, duplicate, invalid, unknown_item).",
    ["outcome"],
)

AGGREGATION_RUNS = Counter(
    "orders_aggregation_runs_total",
    "Runs of the aggregation singleton in this replica, by result (ok, stale).",
    ["result"],
)
# Create every labelled series at 0 when the process starts: a counter that only
# appears on its first increment hides that first jump from rate() and increase().
for _outcome in ("stored", "duplicate", "invalid", "unknown_item"):
    RESULTS_RECEIVED.labels(outcome=_outcome)
for _result in ("ok", "stale"):
    AGGREGATION_RUNS.labels(result=_result)

LABELS = ("negative", "neutral", "positive")


async def publish_pending(
    pool: AsyncConnectionPool, broker: Broker, limit: int
) -> int:
    """Publish up to `limit` unpublished items. Returns how many were published.

    The rows stay locked while they are published and are marked only after
    the broker confirms each message (publisher confirms). If anything fails,
    the transaction rolls back and the rows are tried again later.
    """
    connection = await broker.connection()
    async with pool.connection() as conn, conn.transaction():
        rows = await db.lock_unpublished(conn, limit)
        if not rows:
            return 0
        async with connection.channel(publisher_confirms=True) as channel:
            exchange = await channel.get_exchange(EXCHANGE, ensure=False)
            for batch_id, item_id, text in rows:
                body = json.dumps(
                    {"batch_id": str(batch_id), "item_id": item_id, "text": text}
                ).encode()
                await exchange.publish(
                    aio_pika.Message(
                        body,
                        content_type="application/json",
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        message_id=f"{batch_id}:{item_id}",
                        type="batch.request",
                    ),
                    routing_key=REQUESTS_QUEUE,
                )
        await db.mark_published(conn, [(b, i) for b, i, _ in rows])
    ITEMS_PUBLISHED.inc(len(rows))
    return len(rows)


async def relay_outbox(
    pool: AsyncConnectionPool, broker: Broker, wake: asyncio.Event
) -> None:
    """Forever: publish pending items; sleep until woken or idle time passes.
    On failure (database or broker down), retry with exponential backoff."""
    backoff = 1.0
    while True:
        try:
            published = await publish_pending(pool, broker, settings.RELAY_BATCH_SIZE)
        except asyncio.CancelledError:
            raise
        except Exception as error:  # broker or database unavailable
            log.warning(
                "outbox relay failed (%s); retrying in %.0fs",
                type(error).__name__, backoff,
            )
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)
            continue
        backoff = 1.0
        if published:
            log.info("published %d batch items", published)
        if published == settings.RELAY_BATCH_SIZE:
            continue  # probably more waiting: no pause
        try:
            await asyncio.wait_for(wake.wait(), timeout=settings.RELAY_IDLE_SECONDS)
        except TimeoutError:
            pass
        wake.clear()


class ResultMessage(BaseModel):
    """Contract of a message in batch.results (sent by the worker)."""

    batch_id: uuid.UUID
    item_id: int = Field(ge=0)
    label: str
    score: float = Field(ge=0, le=1)
    model_version: str = Field(min_length=1, max_length=100)
    cached: bool


def parse_result(body: bytes) -> dict | None:
    """Validate a result message. None means invalid (goes to the DLQ)."""
    try:
        result = ResultMessage.model_validate_json(body)
    except ValidationError:
        return None
    if result.label not in LABELS:
        return None
    return result.model_dump()


async def handle_result(pool: AsyncConnectionPool, message) -> None:
    """Store one result, then acknowledge it.

    - valid and new       -> stored, ack
    - already stored      -> duplicate (redelivery), ack: idempotent
    - invalid or unknown  -> reject without requeue: dead-lettered to the DLQ
    - database down       -> nack with requeue: tried again later; after the
                             queue's delivery limit it goes to the DLQ
    """
    result = parse_result(message.body)
    if result is None:
        RESULTS_RECEIVED.labels(outcome="invalid").inc()
        log.warning("invalid result message %s sent to the DLQ", message.message_id)
        await message.reject(requeue=False)
        return
    try:
        stored = await db.store_result(pool, result)
    except db.UnknownItem:
        RESULTS_RECEIVED.labels(outcome="unknown_item").inc()
        log.warning("result for unknown item %s sent to the DLQ", message.message_id)
        await message.reject(requeue=False)
        return
    except OperationalError:
        log.warning("database unavailable; result %s requeued", message.message_id)
        await asyncio.sleep(1)  # avoid a hot redelivery loop
        await message.nack(requeue=True)
        return
    RESULTS_RECEIVED.labels(outcome="stored" if stored else "duplicate").inc()
    await message.ack()


async def consume_results(pool: AsyncConnectionPool, broker: Broker) -> None:
    """Forever: consume batch.results; reconnect with backoff if needed."""
    backoff = 1.0
    while True:
        try:
            connection = await broker.connection()
            async with connection.channel() as channel:
                await channel.set_qos(prefetch_count=20)
                queue = await channel.get_queue(RESULTS_QUEUE, ensure=False)

                async def on_message(message) -> None:
                    try:
                        await handle_result(pool, message)
                    except Exception:
                        # Not acked: the broker redelivers it. Never let one
                        # message stop the consumer.
                        log.exception("unexpected error on %s", message.message_id)

                await queue.consume(on_message)
                log.info("consuming %s", RESULTS_QUEUE)
                backoff = 1.0
                # Block until the broker connection (or channel) goes away,
                # then loop: reconnect and consume again.
                await broker.wait_closed(connection, channel)
                log.warning("broker connection lost; reconnecting the results consumer")
        except asyncio.CancelledError:
            raise
        except Exception as error:
            log.warning(
                "results consumer stopped (%s); restarting in %.0fs",
                type(error).__name__, backoff,
            )
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


async def aggregate_label_stats(pool: AsyncConnectionPool, fence: int) -> None:
    """The singleton job: called by leader.run_as_leader only while this
    replica holds the lock. Raises StaleLeader if the database has already
    seen a newer fencing token."""
    counted = await db.aggregate_label_stats(
        pool, fence, settings.INSTANCE_ID, settings.STATS_WINDOW_HOURS
    )
    if counted is None:
        AGGREGATION_RUNS.labels(result="stale").inc()
        raise StaleLeader(fence)
    AGGREGATION_RUNS.labels(result="ok").inc()
    log.info(
        "aggregation run by %s (fencing token %d): %d predictions in the last %dh",
        settings.INSTANCE_ID, fence, counted, settings.STATS_WINDOW_HOURS,
    )
