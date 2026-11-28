"""
Clerk JWT verification for FastAPI.
Verifies tokens using Clerk's JWKS endpoint.
"""
import time
from typing import Annotated, Any

import httpx
import jwt
from fastapi import Depends, Header, HTTPException
from loguru import logger

from app.core.config import settings

_JWKS_CACHE: dict[str, Any] = {}
_JWKS_FETCHED_AT: float = 0
_JWKS_TTL = 3600  # re-fetch keys every hour


def _get_clerk_jwks_url() -> str:
    issuer = settings.clerk_issuer
    return f"{issuer}/.well-known/jwks.json"


def _fetch_jwks() -> dict[str, Any]:
    global _JWKS_CACHE, _JWKS_FETCHED_AT
    now = time.time()
    if _JWKS_CACHE and (now - _JWKS_FETCHED_AT) < _JWKS_TTL:
        return _JWKS_CACHE
    try:
        resp = httpx.get(_get_clerk_jwks_url(), timeout=5)
        resp.raise_for_status()
        _JWKS_CACHE = resp.json()
        _JWKS_FETCHED_AT = now
        logger.info("Clerk JWKS refreshed")
    except (httpx.HTTPError, ValueError) as exc:
        logger.warning("Failed to fetch Clerk JWKS: {e}", e=exc)
    return _JWKS_CACHE  # stale cache on failure


def _signing_key(token: str) -> jwt.PyJWK:
    kid = jwt.get_unverified_header(token).get("kid")
    if not kid:
        raise jwt.InvalidTokenError("Token header has no 'kid'")
    try:
        return jwt.PyJWKSet.from_dict(_fetch_jwks())[kid]
    except (jwt.PyJWKSetError, KeyError) as exc:
        raise jwt.InvalidTokenError(f"No matching signing key for kid '{kid}'") from exc


def verify_clerk_token(authorization: Annotated[str | None, Header()] = None) -> dict[str, Any]:
    """Dependency — returns the decoded Clerk JWT claims."""
    if not settings.clerk_issuer:
        # Auth not configured — return a dev stub
        return {"sub": "dev_user", "metadata": {"role": "instructor"}}

    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing authorization header")

    token = authorization.removeprefix("Bearer ").strip()

    try:
        return jwt.decode(
            token,
            key=_signing_key(token),
            algorithms=["RS256"],
            options={"verify_aud": False},
        )
    except jwt.InvalidTokenError as exc:
        raise HTTPException(status_code=401, detail=f"Invalid token: {exc}") from exc


Claims = Annotated[dict[str, Any], Depends(verify_clerk_token)]


def require_instructor(claims: Claims) -> dict[str, Any]:
    role = (claims.get("public_metadata") or claims.get("metadata") or {}).get("role", "trainee")
    if role != "instructor":
        raise HTTPException(status_code=403, detail="Instructor access required")
    return claims


def get_user_id(claims: Claims) -> str:
    return claims["sub"]


UserId = Annotated[str, Depends(get_user_id)]
