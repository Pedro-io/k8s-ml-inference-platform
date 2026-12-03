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
