"""API gateway: the single entry point of the platform.

- Authenticates every call (OAuth 2.0 client credentials -> JWT).
- Routes explicit paths only: POST /predict -> inference;
  POST /batches, GET /batches/{id} and GET /stats -> orders. Anything else is 404, so
  internal endpoints (such as the services' /metrics) are never exposed.
- Validates request bodies at the edge, limits the rate per client, adds
  security headers and hides internal failures behind generic errors.
- Protects itself from failing internal services: timeout per call, a circuit
  breaker per service and retries with backoff for idempotent calls
  (resilience.py).

Its OpenAPI document (/docs, /openapi.json) is the public contract of the API.
"""

import logging
import time
import uuid
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from fastapi import Depends, FastAPI, Form, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import Counter, Histogram, start_http_server
from pydantic import BaseModel, Field

import auth
import resilience
import settings
from ratelimit import build_limiter

logging.basicConfig(level=settings.LOG_LEVEL)
log = logging.getLogger("gateway")

LATENCY = Histogram(
    "gateway_request_duration_seconds",
    "Time to answer a request, end to end as seen by the gateway, by route.",
    ["route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
REQUESTS = Counter(
    "gateway_requests_total", "Requests handled, by route and status code.", ["route", "status"]
)
AUTH_FAILURES = Counter("gateway_auth_failures_total", "Requests rejected for a missing or invalid token.")
RATE_LIMITED = Counter("gateway_rate_limited_total", "Requests rejected by the rate limiter.", ["scope"])
UPSTREAM_ERRORS = Counter(
    "gateway_upstream_errors_total",
    "Failed calls to internal services, by service and kind "
    "(timeout, unreachable, server_error, circuit_open).",
    ["upstream", "kind"],
)


_metrics_started = False


def start_metrics_server() -> None:
    """Serve Prometheus metrics on a separate port (METRICS_PORT).

    The gateway is the public entry point: its metrics must not be reachable
    through it. The metrics port has no route in Traefik; only Prometheus,
    inside the cluster, scrapes it. METRICS_PORT=0 disables it (tests).
    """
    global _metrics_started
    if settings.METRICS_PORT and not _metrics_started:
        start_http_server(settings.METRICS_PORT)
        _metrics_started = True


@asynccontextmanager
async def lifespan(app: FastAPI):
    start_metrics_server()
    timeout = httpx.Timeout(settings.UPSTREAM_TIMEOUT_SECONDS)
    app.state.inference = httpx.AsyncClient(base_url=settings.INFERENCE_URL, timeout=timeout)
    app.state.orders = httpx.AsyncClient(base_url=settings.ORDERS_URL, timeout=timeout)
    app.state.limiter = build_limiter()
    app.state.breakers = {
        name: resilience.CircuitBreaker(
            name, settings.BREAKER_FAILURE_THRESHOLD, settings.BREAKER_RESET_SECONDS
        )
        for name in ("inference", "orders")
    }
    if not settings.JWT_SECRET or not settings.CLIENT_SECRET:
        log.error("JWT_SECRET or GATEWAY_CLIENT_SECRET is not set: no token can be issued or accepted")
    try:
        yield
    finally:
        await app.state.inference.aclose()
        await app.state.orders.aclose()


app = FastAPI(
    title="ML inference platform - public API",
    version="0.4.0",
    description="Entry point of the platform. Get a token at /token, then send it as "
    "'Authorization: Bearer <token>'.",
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.CORS_ALLOWED_ORIGINS,
    allow_methods=["GET", "POST"],
    allow_headers=["Authorization", "Content-Type"],
)

# Content-Security-Policy: API responses may load nothing and cannot be framed.
# The interactive docs page needs its scripts and styles from the Swagger CDN.
API_CSP = "default-src 'none'; frame-ancestors 'none'"
DOCS_CSP = (
    "default-src 'self'; script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
    "style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
    "img-src 'self' data: https://fastapi.tiangolo.com; frame-ancestors 'none'"
)


@app.middleware("http")
async def edge(request: Request, call_next):
    """Request id, body size limit, security headers and request metrics."""
    started = time.perf_counter()
    request_id = uuid.uuid4().hex
    request.state.request_id = request_id
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > settings.MAX_BODY_BYTES:
        response = JSONResponse({"detail": "request body too large"}, status_code=413)
    else:
        response = await call_next(request)
    response.headers["X-Request-ID"] = request_id
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
    is_docs = request.url.path in ("/docs", "/docs/oauth2-redirect")
    response.headers["Content-Security-Policy"] = DOCS_CSP if is_docs else API_CSP
    route = request.scope.get("route")
    route_path = getattr(route, "path", "unmatched")
    REQUESTS.labels(route=route_path, status=str(response.status_code)).inc()
    LATENCY.labels(route=route_path).observe(time.perf_counter() - started)
    return response


# ---- authentication ---------------------------------------------------------

class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int


@app.post("/token", response_model=TokenResponse, tags=["auth"])
async def token(
    response: Response,
    grant_type: Annotated[str, Form(max_length=50)],
    client_id: Annotated[str, Form(max_length=200)],
    client_secret: Annotated[str, Form(max_length=500)],
) -> TokenResponse:
    """OAuth 2.0 client credentials: exchange client_id and client_secret for a JWT."""
    allowed, retry_after = await app.state.limiter.allow(
        "token", client_id, settings.TOKEN_RATE_LIMIT_PER_MINUTE
    )
    if not allowed:
        RATE_LIMITED.labels(scope="token").inc()
        raise HTTPException(429, "too many token requests", headers={"Retry-After": str(retry_after)})
    if grant_type != "client_credentials":
        raise HTTPException(400, "unsupported_grant_type")
    if not auth.client_is_valid(client_id, client_secret):
        AUTH_FAILURES.inc()
        raise auth.unauthorized("invalid_client")
    response.headers["Cache-Control"] = "no-store"  # tokens must not be cached
    return TokenResponse(access_token=auth.issue_token(client_id), expires_in=settings.JWT_TTL_SECONDS)


bearer = HTTPBearer(auto_error=False)


async def authenticated(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
) -> dict:
    """Dependency of every protected route: valid token + within the rate limit."""
    if credentials is None:
        AUTH_FAILURES.inc()
        raise auth.unauthorized()
    try:
        claims = auth.verify_token(credentials.credentials)
    except auth.InvalidToken as error:
        AUTH_FAILURES.inc()
        log.info("rejected token (%s)", error)
        raise auth.unauthorized() from error
    allowed, retry_after = await app.state.limiter.allow(
        "api", claims["sub"], settings.RATE_LIMIT_PER_MINUTE
    )
    if not allowed:
        RATE_LIMITED.labels(scope="api").inc()
        raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": str(retry_after)})
    return claims


Claims = Annotated[dict, Depends(authenticated)]


# ---- forwarding to internal services ----------------------------------------

async def forward(
    upstream: str, client: httpx.AsyncClient, method: str, path: str, request: Request,
    body: bytes | None = None, *, idempotent: bool,
) -> Response:
    """Call an internal service (timeout, circuit breaker, retry) and relay its answer.

    `idempotent`: the call may be repeated without changing the result, so
    transient failures are retried. Creating a batch is not idempotent (a retry
    after a lost answer could create the batch twice), so it is never retried.

    4xx answers (validation errors, batch not found) are relayed as they are.
    Timeouts, unreachable services, 5xx and an open circuit become generic
    504/502/503 errors: no internal detail reaches the client.
    """
    headers = {"X-Request-ID": request.state.request_id}
    if body is not None:
        headers["Content-Type"] = "application/json"
    try:
        upstream_response = await resilience.call(
            app.state.breakers[upstream], client, method, path,
            idempotent=idempotent,
            max_attempts=settings.UPSTREAM_MAX_ATTEMPTS,
            backoff_base=settings.RETRY_BASE_SECONDS,
            backoff_cap=settings.RETRY_MAX_SECONDS,
            content=body, headers=headers,
        )
    except resilience.CircuitOpen as error:
        UPSTREAM_ERRORS.labels(upstream=upstream, kind="circuit_open").inc()
        return JSONResponse(
            {"detail": "service unavailable"},
            status_code=503,
            headers={"Retry-After": str(int(error.retry_after + 0.5))},
        )
    except httpx.TimeoutException:
        UPSTREAM_ERRORS.labels(upstream=upstream, kind="timeout").inc()
        log.warning("%s timed out (request %s)", upstream, request.state.request_id)
        return JSONResponse({"detail": "upstream timeout"}, status_code=504)
    except httpx.TransportError as error:
        UPSTREAM_ERRORS.labels(upstream=upstream, kind="unreachable").inc()
        log.warning("%s unreachable: %s (request %s)", upstream, type(error).__name__, request.state.request_id)
        return JSONResponse({"detail": "service unavailable"}, status_code=502)
    if upstream_response.status_code >= 500:
        UPSTREAM_ERRORS.labels(upstream=upstream, kind="server_error").inc()
        log.warning(
            "%s answered %d (request %s)", upstream, upstream_response.status_code, request.state.request_id
        )
        return JSONResponse({"detail": "service unavailable"}, status_code=502)
    relayed = {}
    if "location" in upstream_response.headers:
        relayed["Location"] = upstream_response.headers["location"]
    return Response(
        content=upstream_response.content,
        status_code=upstream_response.status_code,
        media_type=upstream_response.headers.get("content-type", "application/json"),
        headers=relayed,
    )


class PredictRequest(BaseModel):
    text: str = Field(min_length=1, max_length=5000)


class PredictResponse(BaseModel):
    label: str
    score: float
    model_version: str
    cached: bool


class BatchItem(BaseModel):
    text: str = Field(min_length=1, max_length=5000)


class BatchRequest(BaseModel):
    items: list[BatchItem] = Field(min_length=1, max_length=1000)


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


@app.post("/predict", tags=["predictions"], responses={200: {"model": PredictResponse}})
async def predict(payload: PredictRequest, request: Request, claims: Claims) -> Response:
    """Synchronous prediction (the inference service answers right away)."""
    return await forward(
        "inference", app.state.inference, "POST", "/predict", request,
        payload.model_dump_json().encode(), idempotent=True,
    )


@app.post("/batches", status_code=202, tags=["batches"], responses={202: {"model": BatchAccepted}})
async def create_batch(payload: BatchRequest, request: Request, claims: Claims) -> Response:
    """Asynchronous batch: answers 202 at once; poll GET /batches/{batch_id}."""
    return await forward(
        "orders", app.state.orders, "POST", "/batches", request,
        payload.model_dump_json().encode(), idempotent=False,
    )


@app.get("/batches/{batch_id}", tags=["batches"], responses={200: {"model": BatchStatus}})
async def get_batch(batch_id: uuid.UUID, request: Request, claims: Claims) -> Response:
    """Status of a batch and its predictions."""
    return await forward(
        "orders", app.state.orders, "GET", f"/batches/{batch_id}", request, idempotent=True
    )


class HourTotals(BaseModel):
    hour: str
    totals: dict[str, int]


class LastRun(BaseModel):
    run_by: str
    fencing_token: int
    finished_at: str


class Stats(BaseModel):
    hours: list[HourTotals]
    last_run: LastRun | None


@app.get("/stats", tags=["batches"], responses={200: {"model": Stats}})
async def stats(request: Request, claims: Claims) -> Response:
    """Hourly totals per label, computed periodically by one orders replica."""
    return await forward("orders", app.state.orders, "GET", "/stats", request, idempotent=True)


# ---- health -----------------------------------------------------------------

@app.get("/healthz", include_in_schema=False)
async def healthz() -> dict:
    return {"status": "ok"}


@app.get("/readyz", include_in_schema=False)
async def readyz() -> dict:
    """The gateway has no required dependency: internal failures are answered
    per request (502/503/504, circuit breaker) and the rate limiter fails open
    without Redis."""
    return {"status": "ready"}
