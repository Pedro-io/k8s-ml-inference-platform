"""Database access for the orders service (PostgreSQL, psycopg 3).

Every query uses bound parameters (%s): user input is never concatenated into
SQL, which rules out SQL injection.
"""

import uuid
from dataclasses import dataclass
from pathlib import Path

from psycopg import AsyncConnection, errors
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool

import settings

SCHEMA_FILE = Path(__file__).with_name("schema.sql")
# Any constant works: it only has to be the same in every replica.
SCHEMA_LOCK_ID = 7_340_001


def build_pool() -> AsyncConnectionPool:
    conninfo = make_conninfo(
        host=settings.DB_HOST,
        port=settings.DB_PORT,
        dbname=settings.DB_NAME,
        user=settings.DB_USER,
        password=settings.DB_PASSWORD,
        connect_timeout=5,
    )
    # open=False: the pool is opened in the app lifespan, not at import time.
    return AsyncConnectionPool(conninfo, min_size=1, max_size=10, open=False)


async def apply_schema(pool: AsyncConnectionPool) -> None:
    """Create the tables if needed. Safe with several replicas starting together:
    an advisory lock makes them apply the schema one at a time."""
    async with pool.connection() as conn, conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK_ID,))
        await conn.execute(SCHEMA_FILE.read_text())


async def create_batch(pool: AsyncConnectionPool, texts: list[str]) -> uuid.UUID:
    """Store a batch and its items in one transaction: all or nothing."""
    batch_id = uuid.uuid4()
    async with pool.connection() as conn, conn.transaction():
        await conn.execute(
            "INSERT INTO batches (id, item_count) VALUES (%s, %s)",
            (batch_id, len(texts)),
        )
        async with conn.cursor() as cur:
            await cur.executemany(
                "INSERT INTO batch_items (batch_id, item_id, text) VALUES (%s, %s, %s)",
                [(batch_id, item_id, text) for item_id, text in enumerate(texts)],
            )
    return batch_id


@dataclass
class BatchView:
    batch_id: uuid.UUID
    total: int
    published: int
    results: list[dict]

    @property
    def status(self) -> str:
        return batch_status(self.total, self.published, len(self.results))


def batch_status(total: int, published: int, done: int) -> str:
    """accepted: nothing sent to the broker yet; processing: in the queue;
    completed: every item has a stored prediction."""
    if done >= total:
        return "completed"
    if published == 0:
        return "accepted"
    return "processing"


async def get_batch(pool: AsyncConnectionPool, batch_id: uuid.UUID) -> BatchView | None:
    async with pool.connection() as conn:
        row = await (
            await conn.execute(
                """
                SELECT b.item_count,
                       count(i.published_at)
                FROM batches b
                JOIN batch_items i ON i.batch_id = b.id
                WHERE b.id = %s
                GROUP BY b.item_count
                """,
                (batch_id,),
            )
        ).fetchone()
        if row is None:
            return None
        total, published = row
        cur = await conn.execute(
            """
            SELECT item_id, label, score, model_version, cached
            FROM predictions
            WHERE batch_id = %s
            ORDER BY item_id
            """,
            (batch_id,),
        )
        results = [
            {
                "item_id": item_id,
                "label": label,
                "score": score,
                "model_version": model_version,
                "cached": cached,
            }
            for item_id, label, score, model_version, cached in await cur.fetchall()
        ]
    return BatchView(batch_id, total, published, results)


async def lock_unpublished(conn: AsyncConnection, limit: int) -> list[tuple]:
    """Lock up to `limit` unpublished items for the caller's transaction.

    SKIP LOCKED: rows another replica's relay is already publishing are
    skipped instead of waited for, so replicas never publish the same rows
    at the same time.
    """
    cur = await conn.execute(
        """
        SELECT batch_id, item_id, text
        FROM batch_items
        WHERE published_at IS NULL
        ORDER BY batch_id, item_id
        LIMIT %s
        FOR UPDATE SKIP LOCKED
        """,
        (limit,),
    )
    return await cur.fetchall()


async def mark_published(conn: AsyncConnection, keys: list[tuple]) -> None:
    await conn.execute(
        """
        UPDATE batch_items AS i
        SET published_at = now()
        FROM unnest(%s::uuid[], %s::integer[]) AS k (batch_id, item_id)
        WHERE i.batch_id = k.batch_id AND i.item_id = k.item_id
        """,
        ([batch_id for batch_id, _ in keys], [item_id for _, item_id in keys]),
    )


class UnknownItem(Exception):
    """A result refers to a batch item that does not exist."""


async def store_result(pool: AsyncConnectionPool, result: dict) -> bool:
    """Store one prediction. Returns True if stored, False if it was already
    there (a redelivered message): the idempotent consumer in one statement."""
    async with pool.connection() as conn:
        try:
            cur = await conn.execute(
                """
                INSERT INTO predictions
                    (batch_id, item_id, label, score, model_version, cached)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (batch_id, item_id) DO NOTHING
                """,
                (
                    result["batch_id"],
                    result["item_id"],
                    result["label"],
                    result["score"],
                    result["model_version"],
                    result["cached"],
                ),
            )
        except errors.ForeignKeyViolation as error:
            raise UnknownItem from error
    return cur.rowcount == 1


# ---- aggregation singleton (run only by the leader, see leader.py) ----------

async def aggregate_label_stats(
    pool: AsyncConnectionPool, fence: int, run_by: str, window_hours: int
) -> int | None:
    """Recompute hourly totals per label for the last `window_hours` hours.

    Fencing first: the token is compared with the highest one already used,
    in the same transaction as the writes. The row stays locked until commit,
    so two would-be leaders are also serialized here. Returns the number of
    predictions counted, or None if the token is stale (nothing written).
    """
    async with pool.connection() as conn, conn.transaction():
        started = (await (await conn.execute("SELECT now()")).fetchone())[0]
        accepted = await (
            await conn.execute(
                """
                INSERT INTO aggregator_fence (id, fence) VALUES (1, %s)
                ON CONFLICT (id) DO UPDATE SET fence = EXCLUDED.fence
                WHERE aggregator_fence.fence <= EXCLUDED.fence
                RETURNING fence
                """,
                (fence,),
            )
        ).fetchone()
        if accepted is None:
            return None  # a newer token already wrote: write nothing
        await conn.execute(
            """
            INSERT INTO label_stats (hour, label, total, updated_at)
            SELECT date_trunc('hour', created_at), label, count(*), now()
            FROM predictions
            WHERE created_at >= date_trunc('hour', now()) - make_interval(hours => %s)
            GROUP BY 1, 2
            ON CONFLICT (hour, label)
            DO UPDATE SET total = EXCLUDED.total, updated_at = EXCLUDED.updated_at
            """,
            (window_hours,),
        )
        counted = (
            await (
                await conn.execute(
                    """
                    SELECT count(*) FROM predictions
                    WHERE created_at >= date_trunc('hour', now()) - make_interval(hours => %s)
                    """,
                    (window_hours,),
                )
            ).fetchone()
        )[0]
        await conn.execute(
            """
            INSERT INTO aggregation_runs (fence, run_by, started_at, predictions)
            VALUES (%s, %s, %s, %s)
            """,
            (fence, run_by, started, counted),
        )
    return counted


async def get_stats(pool: AsyncConnectionPool, window_hours: int) -> dict:
    """Hourly totals per label and the last aggregation run (who and when)."""
    async with pool.connection() as conn:
        rows = await (
            await conn.execute(
                """
                SELECT hour, label, total FROM label_stats
                WHERE hour >= date_trunc('hour', now()) - make_interval(hours => %s)
                ORDER BY hour, label
                """,
                (window_hours,),
            )
        ).fetchall()
        last = await (
            await conn.execute(
                "SELECT run_by, fence, finished_at FROM aggregation_runs ORDER BY id DESC LIMIT 1"
            )
        ).fetchone()
    hours: dict = {}
    for hour, label, total in rows:
        hours.setdefault(hour, {}).update({label: total})
    return {
        "hours": [{"hour": hour, "totals": totals} for hour, totals in hours.items()],
        "last_run": (
            {"run_by": last[0], "fencing_token": last[1], "finished_at": last[2]} if last else None
        ),
    }
