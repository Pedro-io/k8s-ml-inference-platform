"""Configuration of the gateway, read from environment variables.

Secrets (the JWT signing key and the client credentials) come only from the
environment: .env in Docker Compose, a Secret in Kubernetes.
"""

import os

# Internal services behind the gateway.
INFERENCE_URL = os.getenv("INFERENCE_URL", "http://inference:8000")
ORDERS_URL = os.getenv("ORDERS_URL", "http://orders:8000")
# Never wait forever for an internal service (per attempt).
UPSTREAM_TIMEOUT_SECONDS = float(os.getenv("UPSTREAM_TIMEOUT_SECONDS", "2"))
# Retries of idempotent calls after a transient failure (attempts include the first).
UPSTREAM_MAX_ATTEMPTS = int(os.getenv("UPSTREAM_MAX_ATTEMPTS", "3"))
RETRY_BASE_SECONDS = float(os.getenv("RETRY_BASE_SECONDS", "0.1"))
RETRY_MAX_SECONDS = float(os.getenv("RETRY_MAX_SECONDS", "1"))
# Circuit breaker per internal service: consecutive failures that open it, and
# how long it stays open before letting one trial call through.
BREAKER_FAILURE_THRESHOLD = int(os.getenv("BREAKER_FAILURE_THRESHOLD", "5"))
BREAKER_RESET_SECONDS = float(os.getenv("BREAKER_RESET_SECONDS", "10"))
# Largest request body accepted (a batch of 1000 texts of 5000 characters fits).
MAX_BODY_BYTES = int(os.getenv("MAX_BODY_BYTES", str(6 * 1024 * 1024)))

# JWT: signed with HMAC-SHA256. The key must be long and random.
JWT_SECRET = os.getenv("JWT_SECRET", "")
JWT_ALGORITHM = "HS256"
JWT_ISSUER = os.getenv("JWT_ISSUER", "ml-platform-gateway")
JWT_AUDIENCE = os.getenv("JWT_AUDIENCE", "ml-platform")
JWT_TTL_SECONDS = int(os.getenv("JWT_TTL_SECONDS", "900"))  # 15 minutes

# The registered API client (OAuth 2.0 client credentials).
CLIENT_ID = os.getenv("GATEWAY_CLIENT_ID", "")
CLIENT_SECRET = os.getenv("GATEWAY_CLIENT_SECRET", "")

# Rate limiting per client, in a fixed one-minute window kept in Redis.
REDIS_URL = os.getenv("REDIS_URL", "")
RATE_LIMIT_PER_MINUTE = int(os.getenv("RATE_LIMIT_PER_MINUTE", "60000"))
# Token requests are limited separately (slows down secret guessing).
TOKEN_RATE_LIMIT_PER_MINUTE = int(os.getenv("TOKEN_RATE_LIMIT_PER_MINUTE", "30"))
REDIS_TIMEOUT_SECONDS = float(os.getenv("REDIS_TIMEOUT_SECONDS", "0.2"))

# Browser origins allowed by CORS. Empty: no browser client is expected, so no
# cross-origin access is granted.
CORS_ALLOWED_ORIGINS = [o for o in os.getenv("CORS_ALLOWED_ORIGINS", "").split(",") if o]

# Prometheus metrics on their own port, never exposed through the public route.
METRICS_PORT = int(os.getenv("METRICS_PORT", "9000"))

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
