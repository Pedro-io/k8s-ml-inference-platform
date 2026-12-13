-- Schema of the orders database. Applied at startup; every statement is
-- idempotent (IF NOT EXISTS), so applying it again changes nothing.

-- One row per batch received.
CREATE TABLE IF NOT EXISTS batches (
    id          uuid        PRIMARY KEY,
    item_count  integer     NOT NULL CHECK (item_count > 0),
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Items of each batch. This table is also the outbox: an item with
-- published_at NULL still has to be published to the broker.
CREATE TABLE IF NOT EXISTS batch_items (
    batch_id      uuid        NOT NULL REFERENCES batches (id) ON DELETE CASCADE,
    item_id       integer     NOT NULL CHECK (item_id >= 0),
    text          text        NOT NULL,
    published_at  timestamptz,
    PRIMARY KEY (batch_id, item_id)
);

-- Lets the relay find unpublished items without scanning the whole table.
CREATE INDEX IF NOT EXISTS batch_items_unpublished
    ON batch_items (batch_id, item_id)
    WHERE published_at IS NULL;

-- Prediction history. The primary key (batch_id, item_id) is what makes the
-- results consumer idempotent: storing the same result twice is a no-op.
CREATE TABLE IF NOT EXISTS predictions (
    batch_id       uuid             NOT NULL,
    item_id        integer          NOT NULL,
    label          text             NOT NULL,
    score          double precision NOT NULL,
    model_version  text             NOT NULL,
    cached         boolean          NOT NULL,
    created_at     timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, item_id),
    FOREIGN KEY (batch_id, item_id)
        REFERENCES batch_items (batch_id, item_id) ON DELETE CASCADE
);

-- Hourly totals per label, written only by the leader replica (aggregation
-- singleton, see leader.py). Recomputed from predictions on every run.
CREATE TABLE IF NOT EXISTS label_stats (
    hour        timestamptz NOT NULL,
    label       text        NOT NULL,
    total       integer     NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (hour, label)
);

-- Fencing: the highest token that has written label_stats. A write with a
-- lower token (a leader that lost its lease without noticing) is refused.
CREATE TABLE IF NOT EXISTS aggregator_fence (
    id     smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    fence  bigint   NOT NULL
);

-- Audit trail of every aggregation run: who ran it, with which token, when.
-- Evidence that only one replica runs the job at a time.
CREATE TABLE IF NOT EXISTS aggregation_runs (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    fence        bigint      NOT NULL,
    run_by       text        NOT NULL,
    started_at   timestamptz NOT NULL,
    finished_at  timestamptz NOT NULL DEFAULT now(),
    predictions  integer     NOT NULL
);
