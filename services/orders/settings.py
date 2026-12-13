"""Configuration of the orders service, read from environment variables.

Nothing sensitive is hard-coded: credentials come from the environment
(.env in Docker Compose, a Secret in Kubernetes).
"""

import os

# Database owned by this service (database per service: no other service connects to it).
DB_HOST = os.getenv("ORDERS_DB_HOST", "orders-db")
DB_PORT = int(os.getenv("ORDERS_DB_PORT", "5432"))
DB_NAME = os.getenv("ORDERS_DB_NAME", "orders")
DB_USER = os.getenv("ORDERS_DB_USER", "orders")
DB_PASSWORD = os.getenv("ORDERS_DB_PASSWORD", "")

# Message broker (RabbitMQ).
BROKER_HOST = os.getenv("BROKER_HOST", "broker")
BROKER_PORT = int(os.getenv("BROKER_PORT", "5672"))
BROKER_USER = os.getenv("BROKER_USER", "")
BROKER_PASSWORD = os.getenv("BROKER_PASSWORD", "")

# Batch limits (input validation).
MAX_ITEMS_PER_BATCH = int(os.getenv("MAX_ITEMS_PER_BATCH", "1000"))
MAX_TEXT_LENGTH = 5000  # same limit as the inference service

# Outbox relay: how many items to publish per round and how long to wait
# between rounds when there is nothing to do.
RELAY_BATCH_SIZE = int(os.getenv("RELAY_BATCH_SIZE", "100"))
RELAY_IDLE_SECONDS = float(os.getenv("RELAY_IDLE_SECONDS", "2"))

# Coordination (aggregation singleton): lock with a lease in Redis.
# Empty REDIS_URL disables the aggregation job.
REDIS_URL = os.getenv("REDIS_URL", "")
REDIS_TIMEOUT_SECONDS = float(os.getenv("REDIS_TIMEOUT_SECONDS", "1"))
# Name of this replica in the lock and in the audit trail (the pod or container name).
INSTANCE_ID = os.getenv("HOSTNAME", "orders")
# The lease must be several renew periods long: a leader that misses one
# renewal (a slow network call) keeps the lock.
LOCK_LEASE_SECONDS = float(os.getenv("LOCK_LEASE_SECONDS", "15"))
LOCK_RENEW_SECONDS = float(os.getenv("LOCK_RENEW_SECONDS", "5"))
AGGREGATION_INTERVAL_SECONDS = float(os.getenv("AGGREGATION_INTERVAL_SECONDS", "10"))
STATS_WINDOW_HOURS = int(os.getenv("STATS_WINDOW_HOURS", "24"))

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
