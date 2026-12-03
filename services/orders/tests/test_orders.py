"""Unit tests of the orders service logic (no database or broker needed)."""

import asyncio
import json
import uuid

from fastapi.testclient import TestClient
from psycopg import OperationalError

import broker
import db
import main
import settings
import tasks


# ---- input validation (POST /batches) -------------------------------------
# TestClient without "with": the lifespan (database, broker) is not started.
# Invalid input is rejected by validation before any handler code runs.

client = TestClient(main.app)


def test_empty_batch_is_rejected():
    assert client.post("/batches", json={"items": []}).status_code == 422


def test_empty_text_is_rejected():
    assert client.post("/batches", json={"items": [{"text": ""}]}).status_code == 422


def test_batch_over_the_limit_is_rejected():
    items = [{"text": "x"}] * (settings.MAX_ITEMS_PER_BATCH + 1)
    assert client.post("/batches", json={"items": items}).status_code == 422


def test_invalid_batch_id_is_rejected():
    assert client.get("/batches/not-a-uuid").status_code == 422


# ---- batch status ----------------------------------------------------------

def test_batch_status():
    assert db.batch_status(total=3, published=0, done=0) == "accepted"
    assert db.batch_status(total=3, published=3, done=1) == "processing"
    assert db.batch_status(total=3, published=3, done=3) == "completed"


# ---- broker topology -------------------------------------------------------

def test_work_queues_dead_letter_to_their_dlq():
    args = broker.queue_arguments("batch.requests")
    assert args["x-dead-letter-exchange"] == "batches.dlx"
    assert args["x-dead-letter-routing-key"] == "batch.requests.dlq"
    assert args["x-delivery-limit"] == 3


# ---- results consumer ------------------------------------------------------

def result_body(**overrides) -> bytes:
    body = {
        "batch_id": str(uuid.uuid4()),
        "item_id": 0,
        "label": "positive",
        "score": 0.9,
        "model_version": "mock-1.0.0",
        "cached": False,
    }
    body.update(overrides)
    return json.dumps(body).encode()


class FakeMessage:
    """Records what the consumer did with a message."""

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


def handle(body: bytes, store) -> str:
    async def run():
        original = db.store_result
        db.store_result = store
        try:
            message = FakeMessage(body)
            await tasks.handle_result(pool=None, message=message)
            return message.outcome
        finally:
            db.store_result = original

    return asyncio.run(run())


async def stored(pool, result):
    return True


async def already_stored(pool, result):
    return False


async def unknown_item(pool, result):
    raise db.UnknownItem


async def database_down(pool, result):
    raise OperationalError("connection refused")


def test_new_result_is_stored_and_acked():
    assert handle(result_body(), stored) == "ack"


def test_redelivered_result_is_acked_without_duplicating():
    # The database ignores the second insert (primary key); the message is
    # still acknowledged, so the broker stops redelivering it.
    assert handle(result_body(), already_stored) == "ack"


def test_invalid_result_goes_to_the_dlq():
    assert handle(b"not json", stored) == "dead-letter"
    assert handle(result_body(label="bad"), stored) == "dead-letter"
    assert handle(result_body(score=7), stored) == "dead-letter"


def test_result_for_unknown_item_goes_to_the_dlq():
    assert handle(result_body(), unknown_item) == "dead-letter"


def test_result_is_requeued_while_database_is_down(monkeypatch):
    async def no_sleep(seconds):
        return None

    monkeypatch.setattr(tasks.asyncio, "sleep", no_sleep)
    assert handle(result_body(), database_down) == "requeue"
