"""RabbitMQ topology and connection for the worker (aio-pika).

Must stay identical to services/orders/broker.py: RabbitMQ refuses to
redeclare a queue with different arguments.

Topology (declared idempotently by every service that uses it, with the same
arguments; the worker declares the same objects):

    exchange "batches" (direct)
        "batch.requests" -> queue batch.requests   (orders -> worker)
        "batch.results"  -> queue batch.results    (worker -> orders)
    exchange "batches.dlx" (direct, dead-letter exchange)
        "batch.requests.dlq" -> queue batch.requests.dlq
        "batch.results.dlq"  -> queue batch.results.dlq

The work queues are quorum queues (replicated, durable) with a delivery limit:
a message redelivered more than DELIVERY_LIMIT times is dead-lettered to its
DLQ instead of looping forever ("poison message"). Invalid messages are
rejected without requeue and go straight to the DLQ.
"""

import asyncio
import contextlib
import logging

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractConnection

import settings

log = logging.getLogger("worker.broker")

EXCHANGE = "batches"
DEAD_LETTER_EXCHANGE = "batches.dlx"
REQUESTS_QUEUE = "batch.requests"
RESULTS_QUEUE = "batch.results"
DELIVERY_LIMIT = 3


def queue_arguments(queue: str) -> dict:
    return {
        "x-queue-type": "quorum",
        "x-delivery-limit": DELIVERY_LIMIT,
        "x-dead-letter-exchange": DEAD_LETTER_EXCHANGE,
        "x-dead-letter-routing-key": f"{queue}.dlq",
    }


async def declare_topology(channel: AbstractChannel) -> None:
    exchange = await channel.declare_exchange(
        EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
    )
    dlx = await channel.declare_exchange(
        DEAD_LETTER_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
    )
    for name in (REQUESTS_QUEUE, RESULTS_QUEUE):
        queue = await channel.declare_queue(
            name, durable=True, arguments=queue_arguments(name)
        )
        await queue.bind(exchange, routing_key=name)
        dlq = await channel.declare_queue(
            f"{name}.dlq", durable=True, arguments={"x-queue-type": "quorum"}
        )
        await dlq.bind(dlx, routing_key=f"{name}.dlq")


class Broker:
    """Connection to RabbitMQ, opened lazily and reopened after a failure.

    A plain (non-robust) connection plus our own reconnect loops: when the
    broker goes away, the connection closes, consumers notice it through
    wait_closed() and start over with a fresh connection and channel. This is
    more predictable than the library's automatic consumer restoration, which
    left a consumer silently stuck after a broker restart.
    """

    def __init__(self) -> None:
        self._connection: AbstractConnection | None = None
        self._lock = asyncio.Lock()

    async def connection(self) -> AbstractConnection:
        async with self._lock:
            # A connection dropped by the broker is not "closed" until we close it;
            # only its `connected` event is cleared. So test `connected` instead.
            if not self.connected:
                if self._connection is not None:
                    with contextlib.suppress(Exception):
                        await self._connection.close()
                connection = await aio_pika.connect(
                    host=settings.BROKER_HOST,
                    port=settings.BROKER_PORT,
                    login=settings.BROKER_USER,
                    password=settings.BROKER_PASSWORD,
                    timeout=5,
                )
                async with connection.channel() as channel:
                    await declare_topology(channel)
                self._connection = connection
                log.info("connected to the broker and declared the topology")
            return self._connection

    @staticmethod
    async def wait_closed(connection: AbstractConnection, channel: AbstractChannel) -> None:
        """Return when the channel or its connection closes (broker gone, etc.)."""
        waiters = [
            asyncio.ensure_future(channel.closed()),
            asyncio.ensure_future(connection.closed()),
        ]
        try:
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for waiter in waiters:
                waiter.cancel()

    @property
    def connected(self) -> bool:
        return (
            self._connection is not None
            and not self._connection.is_closed
            and self._connection.connected.is_set()
        )

    async def close(self) -> None:
        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()
