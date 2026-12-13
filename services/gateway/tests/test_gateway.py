"""Tests of the gateway: authentication, forwarding, errors and edge protections.

Internal services are replaced by httpx.MockTransport and the rate limiter by
a fake, so no inference, orders or Redis is needed.
"""

import base64
import json
import time

import httpx
import jwt
import pytest
from fastapi.testclient import TestClient

import auth
import main
import settings

SECRET = "test-signing-key-that-is-long-enough-for-hs256"


class FakeLimiter:
    def __init__(self, allowed=True):
        self.allowed = allowed

    async def allow(self, scope, subject, limit):
        return self.allowed, 42


@pytest.fixture
def gateway(monkeypatch):
    """A TestClient whose upstream answers are set per test: gateway.answer = fn."""
    monkeypatch.setattr(settings, "METRICS_PORT", 0)
    monkeypatch.setattr(settings, "JWT_SECRET", SECRET)
    monkeypatch.setattr(settings, "CLIENT_ID", "demo-client")
    monkeypatch.setattr(settings, "CLIENT_SECRET", "demo-secret")
    monkeypatch.setattr(settings, "RETRY_BASE_SECONDS", 0.001)
    monkeypatch.setattr(settings, "RETRY_MAX_SECONDS", 0.001)
    calls = []

    def default_answer(request):
        return httpx.Response(200, json={"ok": True})

    state = {"answer": default_answer}

    def handler(request):
        calls.append(request)
        return state["answer"](request)

    with TestClient(main.app) as client:
        transport = httpx.MockTransport(handler)
        main.app.state.inference = httpx.AsyncClient(base_url="http://inference", transport=transport)
        main.app.state.orders = httpx.AsyncClient(base_url="http://orders", transport=transport)
        main.app.state.limiter = FakeLimiter()
        client.calls = calls
        client.state = state
        yield client


def get_token(client) -> str:
    response = client.post(
        "/token",
        data={"grant_type": "client_credentials", "client_id": "demo-client", "client_secret": "demo-secret"},
    )
    assert response.status_code == 200
    return response.json()["access_token"]


def bearer(token):
    return {"Authorization": f"Bearer {token}"}


# ---- token endpoint -----------------------------------------------------------

def test_valid_client_gets_a_token_that_is_not_cached(gateway):
    response = gateway.post(
        "/token",
        data={"grant_type": "client_credentials", "client_id": "demo-client", "client_secret": "demo-secret"},
    )
    assert response.status_code == 200
    assert response.json()["token_type"] == "bearer"
    assert response.headers["Cache-Control"] == "no-store"


def test_wrong_secret_gets_no_token(gateway):
    response = gateway.post(
        "/token",
        data={"grant_type": "client_credentials", "client_id": "demo-client", "client_secret": "guess"},
    )
    assert response.status_code == 401


def test_unsupported_grant_type(gateway):
    response = gateway.post(
        "/token",
        data={"grant_type": "password", "client_id": "demo-client", "client_secret": "demo-secret"},
    )
    assert response.status_code == 400


# ---- protected routes: 401 without a valid token ------------------------------

def test_request_without_token_is_rejected_with_401(gateway):
    response = gateway.post("/predict", json={"text": "oi"})
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"
    assert gateway.calls == []  # nothing reached the internal service


def forged(claims, key=SECRET, algorithm="HS256"):
    return jwt.encode(claims, key, algorithm=algorithm)


def valid_claims(**overrides):
    now = int(time.time())
    claims = {
        "sub": "demo-client", "iss": settings.JWT_ISSUER, "aud": settings.JWT_AUDIENCE,
        "iat": now, "exp": now + 60,
    }
    claims.update(overrides)
    return claims


def unsigned_token(claims):
    """A token with alg "none": no signature at all."""
    def part(data):
        return base64.urlsafe_b64encode(json.dumps(data).encode()).rstrip(b"=").decode()
    return f"{part({'alg': 'none', 'typ': 'JWT'})}.{part(claims)}."


@pytest.mark.parametrize(
    "token",
    [
        "not-a-jwt",
        forged(valid_claims(exp=int(time.time()) - 10)),  # expired
        forged(valid_claims(), key="another-key-of-sufficient-length-1234567"),  # wrong signature
        forged(valid_claims(aud="someone-else")),  # wrong audience
        forged(valid_claims(iss="evil-issuer")),  # wrong issuer
        unsigned_token(valid_claims()),  # alg: none
    ],
    ids=["garbage", "expired", "wrong-key", "wrong-audience", "wrong-issuer", "alg-none"],
)
def test_invalid_tokens_are_rejected(gateway, token):
    response = gateway.post("/predict", json={"text": "oi"}, headers=bearer(token))
    assert response.status_code == 401
    assert gateway.calls == []


# ---- forwarding ---------------------------------------------------------------

def test_valid_token_reaches_the_inference_service(gateway):
    prediction = {"label": "positive", "score": 0.9, "model_version": "mock", "cached": False}
    gateway.state["answer"] = lambda r: httpx.Response(200, json=prediction)

    response = gateway.post("/predict", json={"text": "oi"}, headers=bearer(get_token(gateway)))

    assert response.status_code == 200
    assert response.json() == prediction
    [call] = gateway.calls
    assert call.url.path == "/predict"
    assert json.loads(call.content) == {"text": "oi"}
    assert "authorization" not in call.headers  # the token stays at the edge


def test_batch_is_accepted_and_location_is_relayed(gateway):
    gateway.state["answer"] = lambda r: httpx.Response(
        202, json={"batch_id": "x"}, headers={"Location": "/batches/x"}
    )
    response = gateway.post("/batches", json={"items": [{"text": "a"}]}, headers=bearer(get_token(gateway)))
    assert response.status_code == 202
    assert response.headers["Location"] == "/batches/x"


def test_invalid_body_is_rejected_at_the_edge(gateway):
    token = get_token(gateway)
    assert gateway.post("/predict", json={"text": ""}, headers=bearer(token)).status_code == 422
    assert gateway.post("/batches", json={"items": []}, headers=bearer(token)).status_code == 422
    assert gateway.get("/batches/not-a-uuid", headers=bearer(token)).status_code == 422
    assert gateway.calls == []


def test_only_explicit_routes_exist(gateway):
    token = get_token(gateway)
    assert gateway.get("/predict/../metrics", headers=bearer(token)).status_code == 404
    assert gateway.get("/internal", headers=bearer(token)).status_code == 404
    assert gateway.get("/metrics").status_code == 404  # metrics live on a separate port


# ---- internal failures become generic errors ----------------------------------

def test_upstream_timeout_is_a_504(gateway):
    def timeout(request):
        raise httpx.ReadTimeout("slow")

    gateway.state["answer"] = timeout
    response = gateway.post("/predict", json={"text": "oi"}, headers=bearer(get_token(gateway)))
    assert response.status_code == 504


def test_upstream_crash_is_a_generic_502(gateway):
    gateway.state["answer"] = lambda r: httpx.Response(500, text="Traceback ... db password=...")
    response = gateway.post("/predict", json={"text": "oi"}, headers=bearer(get_token(gateway)))
    assert response.status_code == 502
    assert "Traceback" not in response.text and "password" not in response.text


def test_inference_pod_lost_mid_request_is_retried_transparently(gateway):
    answers = iter([httpx.ConnectError("connection refused")])

    def flaky(request):
        error = next(answers, None)
        if error:
            raise error
        return httpx.Response(200, json={"label": "positive"})

    gateway.state["answer"] = flaky
    response = gateway.post("/predict", json={"text": "oi"}, headers=bearer(get_token(gateway)))
    assert response.status_code == 200
    assert len(gateway.calls) == 2


def test_batch_creation_is_not_retried(gateway):
    gateway.state["answer"] = lambda r: httpx.Response(500)
    response = gateway.post("/batches", json={"items": [{"text": "oi"}]}, headers=bearer(get_token(gateway)))
    assert response.status_code == 502
    assert len(gateway.calls) == 1  # a retry could create the batch twice


def test_open_circuit_answers_503_without_calling_the_service(gateway):
    def down(request):
        raise httpx.ConnectError("connection refused")

    gateway.state["answer"] = down
    headers = bearer(get_token(gateway))
    # 3 attempts per request; the 5th consecutive failure opens the circuit.
    for _ in range(2):
        gateway.post("/predict", json={"text": "oi"}, headers=headers)
    calls_before = len(gateway.calls)
    response = gateway.post("/predict", json={"text": "oi"}, headers=headers)
    assert response.status_code == 503
    assert int(response.headers["Retry-After"]) >= 1
    assert len(gateway.calls) == calls_before  # failed fast
    # orders has its own breaker: a broken inference does not block batches.
    gateway.state["answer"] = lambda r: httpx.Response(202, json={"ok": True})
    assert gateway.post("/batches", json={"items": [{"text": "oi"}]}, headers=headers).status_code == 202


def test_stats_are_forwarded_to_orders(gateway):
    gateway.state["answer"] = lambda r: httpx.Response(200, json={"hours": [], "last_run": None})
    response = gateway.get("/stats", headers=bearer(get_token(gateway)))
    assert response.status_code == 200
    assert gateway.calls[-1].url.path == "/stats"
    assert gateway.get("/stats").status_code == 401


def test_latency_is_measured_per_route(gateway):
    before = main.LATENCY.labels(route="/predict")._sum.get()
    gateway.post("/predict", json={"text": "oi"}, headers=bearer(get_token(gateway)))
    assert main.LATENCY.labels(route="/predict")._sum.get() > before


def test_upstream_not_found_is_relayed(gateway):
    gateway.state["answer"] = lambda r: httpx.Response(404, json={"detail": "batch not found"})
    response = gateway.get(
        "/batches/6f1e2d3c-0000-4000-8000-000000000000", headers=bearer(get_token(gateway))
    )
    assert response.status_code == 404


# ---- edge protections ---------------------------------------------------------

def test_rate_limited_client_gets_429(gateway):
    token = get_token(gateway)
    main.app.state.limiter = FakeLimiter(allowed=False)
    response = gateway.post("/predict", json={"text": "oi"}, headers=bearer(token))
    assert response.status_code == 429
    assert response.headers["Retry-After"] == "42"


def test_too_large_body_is_rejected(gateway, monkeypatch):
    monkeypatch.setattr(settings, "MAX_BODY_BYTES", 10)
    response = gateway.post("/predict", json={"text": "a text longer than ten bytes"})
    assert response.status_code == 413


def test_security_headers_are_present(gateway):
    response = gateway.post("/predict", json={"text": "oi"})  # even on errors
    assert response.headers["X-Content-Type-Options"] == "nosniff"
    assert response.headers["X-Frame-Options"] == "DENY"
    assert "default-src 'none'" in response.headers["Content-Security-Policy"]
    assert "max-age=" in response.headers["Strict-Transport-Security"]
    assert "access-control-allow-origin" not in response.headers  # CORS closed


def test_no_token_can_be_issued_without_configured_secrets(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_ID", "")
    monkeypatch.setattr(settings, "CLIENT_SECRET", "")
    assert auth.client_is_valid("", "") is False
