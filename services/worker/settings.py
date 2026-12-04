"""Configuration of the worker, read from environment variables."""

import os

# Message broker (RabbitMQ).
BROKER_HOST = os.getenv("BROKER_HOST", "broker")
BROKER_PORT = int(os.getenv("BROKER_PORT", "5672"))
BROKER_USER = os.getenv("BROKER_USER", "")
BROKER_PASSWORD = os.getenv("BROKER_PASSWORD", "")
# How many unacknowledged messages one worker holds at a time.
PREFETCH_COUNT = int(os.getenv("PREFETCH_COUNT", "10"))

# Inference service.
INFERENCE_URL = os.getenv("INFERENCE_URL", "http://inference:8000")
# Never wait forever for a remote call.
INFERENCE_TIMEOUT_SECONDS = float(os.getenv("INFERENCE_TIMEOUT_SECONDS", "2"))
# Attempts per message before giving the message back to the queue.
INFERENCE_MAX_ATTEMPTS = int(os.getenv("INFERENCE_MAX_ATTEMPTS", "5"))
# Exponential backoff between attempts: base * 2^n seconds, capped, with jitter.
RETRY_BASE_SECONDS = float(os.getenv("RETRY_BASE_SECONDS", "0.5"))
RETRY_MAX_SECONDS = float(os.getenv("RETRY_MAX_SECONDS", "8"))

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
