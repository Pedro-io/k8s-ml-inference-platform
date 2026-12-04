"""Authentication at the edge: OAuth 2.0 client credentials and JWT.

1. The client exchanges client_id + client_secret for an access token
   (POST /token). The token is a JWT signed with HS256 that expires.
2. Every protected call carries "Authorization: Bearer <token>"; the gateway
   checks signature, expiry, issuer and audience before forwarding anything.

Internal services trust the gateway: they are not reachable from outside the
cluster (no route), so the token is checked once, at the edge.
"""

import hmac
import time
import uuid

import jwt
from fastapi import HTTPException, status

import settings


class InvalidToken(Exception):
    pass


def client_is_valid(client_id: str, client_secret: str) -> bool:
    """Compare credentials in constant time: the response time does not reveal
    how many characters of a guessed secret were right."""
    if not settings.CLIENT_ID or not settings.CLIENT_SECRET:
        return False  # no client configured: nobody gets a token
    id_ok = hmac.compare_digest(client_id.encode(), settings.CLIENT_ID.encode())
    secret_ok = hmac.compare_digest(client_secret.encode(), settings.CLIENT_SECRET.encode())
    return id_ok and secret_ok


def issue_token(client_id: str, now: float | None = None) -> str:
    now = time.time() if now is None else now
    claims = {
        "sub": client_id,  # who the token belongs to
        "iss": settings.JWT_ISSUER,  # who issued it
        "aud": settings.JWT_AUDIENCE,  # who it is meant for
        "iat": int(now),  # issued at
        "exp": int(now) + settings.JWT_TTL_SECONDS,  # expiry
        "jti": uuid.uuid4().hex,  # unique token id
    }
    return jwt.encode(claims, settings.JWT_SECRET, algorithm=settings.JWT_ALGORITHM)


def verify_token(token: str) -> dict:
    """Return the claims of a valid token, or raise InvalidToken.

    `algorithms` is fixed to HS256: a token declaring another algorithm, such as
    "none" (unsigned), is rejected. exp, iss and aud are required and checked.
    """
    try:
        return jwt.decode(
            token,
            settings.JWT_SECRET,
            algorithms=[settings.JWT_ALGORITHM],
            audience=settings.JWT_AUDIENCE,
            issuer=settings.JWT_ISSUER,
            options={"require": ["exp", "iat", "iss", "aud", "sub"]},
        )
    except jwt.PyJWTError as error:
        raise InvalidToken(type(error).__name__) from error


def unauthorized(detail: str = "invalid or missing token") -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=detail,
        headers={"WWW-Authenticate": "Bearer"},
    )
