"""Orders service: receives prediction batches and keeps their history.

POST /batches stores the batch in this service's own database and answers 202
right away; the items reach the worker asynchronously through RabbitMQ (see
tasks.py). GET /batches/{id} returns the batch status and its predictions.
GET /stats returns hourly totals per label, computed by a periodic job that only
one replica runs at a time (lock with a lease in Redis, see leader.py).
"""

import asyncio
import contextlib
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime

import redis.asyncio as redis
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import JSONResponse
from prometheus_client import Counter, make_asgi_app
from psycopg import OperationalError
from pydantic import BaseModel, Field

import db
import settings
import tasks
from broker import Broker
from leader import LeaseLock, run_as_leader

logging.basicConfig(level=settings.LOG_LEVEL)
log = logging.getLogger("orders")

BATCHES_CREATED = Counter("orders_batches_created_total", "Batches accepted.")
ITEMS_RECEIVED = Counter("orders_items_received_total", "Batch items accepted.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start-up: open the pool, apply the schema, start the background tasks.
    Shut-down: stop the tasks and close the connections."""
    pool = db.build_pool()
    await pool.open(wait=True, timeout=30)
    await db.apply_schema(pool)
    broker = Broker()
    wake = asyncio.Event()
    background = [
        asyncio.create_task(tasks.relay_outbox(pool, broker, wake), name="relay"),
        asyncio.create_task(tasks.consume_results(pool, broker), name="results"),
    ]
    lock, client = None, None
    if settings.REDIS_URL:
        client = redis.Redis.from_url(
            settings.REDIS_URL,
            socket_connect_timeout=settings.REDIS_TIMEOUT_SECONDS,
            socket_timeout=settings.REDIS_TIMEOUT_SECONDS,
        )
        lock = LeaseLock(client, "aggregator", settings.INSTANCE_ID, settings.LOCK_LEASE_SECONDS)
        background.append(
            asyncio.create_task(
                run_as_leader(
                    lock,
                    lambda fence: tasks.aggregate_label_stats(pool, fence),
                    settings.AGGREGATION_INTERVAL_SECONDS,
                    settings.LOCK_RENEW_SECONDS,
                ),
                name="aggregator",
            )
        )
    else:
        log.warning("REDIS_URL not set: the aggregation job is disabled")
    app.state.pool, app.state.broker, app.state.wake = pool, broker, wake
    try:
        yield
    finally:
        for task in background:
            task.cancel()
        for task in background:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if lock is not None:
            # Hand over at once instead of after the lease expires.
            with contextlib.suppress(redis.RedisError):
                if lock.held:
                    await lock.release()
                    log.warning("%s released the aggregator lock", settings.INSTANCE_ID)
            await client.aclose()
        await broker.close()
        await pool.close()


app = FastAPI(title="orders", version="0.2.1", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


class BatchItem(BaseModel):
    text: str = Field(min_length=1, max_length=settings.MAX_TEXT_LENGTH)


class BatchRequest(BaseModel):
    items: list[BatchItem] = Field(min_length=1, max_length=settings.MAX_ITEMS_PER_BATCH)


class BatchAccepted(BaseModel):
    batch_id: uuid.UUID
    status: str
    items: int


class Prediction(BaseModel):
    item_id: int
    label: str
    score: float
    model_version: str
    cached: bool


class BatchStatus(BaseModel):
    batch_id: uuid.UUID
    status: str
    total: int
    completed: int
    results: list[Prediction]


def unavailable() -> HTTPException:
    # Generic message: no database or infrastructure details reach the client.
    return HTTPException(status_code=503, detail="service temporarily unavailable")


@app.post("/batches", status_code=202, response_model=BatchAccepted)
async def create_batch(request: BatchRequest, response: Response) -> BatchAccepted:
    """Accept a batch for asynchronous processing (202 Accepted).

    The client does not wait for the predictions: it polls GET /batches/{id}.
    """
    texts = [item.text for item in request.items]
    try:
        batch_id = await db.create_batch(app.state.pool, texts)
    except OperationalError as error:
        log.warning("could not store batch (%s)", type(error).__name__)
        raise unavailable() from error
    app.state.wake.set()  # tell the relay there is something to publish
    BATCHES_CREATED.inc()
    ITEMS_RECEIVED.inc(len(texts))
    response.headers["Location"] = f"/batches/{batch_id}"
    return BatchAccepted(batch_id=batch_id, status="accepted", items=len(texts))


@app.get("/batches/{batch_id}", response_model=BatchStatus)
async def get_batch(batch_id: uuid.UUID) -> BatchStatus:
    try:
        view = await db.get_batch(app.state.pool, batch_id)
    except OperationalError as error:
        log.warning("could not read batch (%s)", type(error).__name__)
        raise unavailable() from error
    if view is None:
        raise HTTPException(status_code=404, detail="batch not found")
    return BatchStatus(
        batch_id=view.batch_id,
        status=view.status,
        total=view.total,
        completed=len(view.results),
        results=view.results,
    )


class LastRun(BaseModel):
    run_by: str
    fencing_token: int
    finished_at: datetime


class HourTotals(BaseModel):
    hour: datetime
    totals: dict[str, int]


class Stats(BaseModel):
    hours: list[HourTotals]
    last_run: LastRun | None


@app.get("/stats", response_model=Stats)
async def stats() -> Stats:
    """Hourly totals per label in the last STATS_WINDOW_HOURS hours, and which
    replica computed them last (the leader of the aggregation job)."""
    try:
        return Stats(**await db.get_stats(app.state.pool, settings.STATS_WINDOW_HOURS))
    except OperationalError as error:
        log.warning("could not read stats (%s)", type(error).__name__)
        raise unavailable() from error


@app.get("/healthz")
async def healthz() -> dict:
    """Liveness: the process is up."""
    return {"status": "ok"}


@app.get("/readyz")
async def readyz() -> JSONResponse:
    """Readiness: the database is required (without it nothing can be stored),
    so the pod reports not ready while it is unreachable. The broker is not
    required: batches wait in the outbox until it is back."""
    database = "up"
    try:
        async with app.state.pool.connection(timeout=2) as conn:
            await conn.execute("SELECT 1")
    except Exception:
        database = "down"
    body = {
        "status": "ready" if database == "up" else "not ready",
        "database": database,
        "broker": "up" if app.state.broker.connected else "down",
    }
    return JSONResponse(body, status_code=200 if database == "up" else 503)
