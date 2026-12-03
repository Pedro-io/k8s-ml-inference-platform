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

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
