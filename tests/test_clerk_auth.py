import json

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException

from app.core import clerk_auth
from app.core.config import settings

KID = "test-key-1"


@pytest.fixture
def rsa_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@pytest.fixture(autouse=True)
def clerk_configured(monkeypatch, rsa_key):
    public_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(rsa_key.public_key()))
    public_jwk.update({"kid": KID, "use": "sig", "alg": "RS256"})
    monkeypatch.setattr(settings, "clerk_issuer", "https://example.clerk.accounts.dev")
    monkeypatch.setattr(clerk_auth, "_fetch_jwks", lambda: {"keys": [public_jwk]})


def _token(key, kid=KID, **claims):
    return jwt.encode({"sub": "user_123", **claims}, key, algorithm="RS256", headers={"kid": kid})


def test_valid_token_returns_claims(rsa_key):
    claims = clerk_auth.verify_clerk_token(f"Bearer {_token(rsa_key, aud='ignored')}")
    assert claims["sub"] == "user_123"


def test_missing_header_is_401():
    with pytest.raises(HTTPException) as exc:
        clerk_auth.verify_clerk_token(None)
    assert exc.value.status_code == 401


def test_unknown_kid_is_401(rsa_key):
    with pytest.raises(HTTPException) as exc:
        clerk_auth.verify_clerk_token(f"Bearer {_token(rsa_key, kid='other')}")
    assert exc.value.status_code == 401


def test_wrong_signature_is_401():
    other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    with pytest.raises(HTTPException) as exc:
        clerk_auth.verify_clerk_token(f"Bearer {_token(other_key)}")
    assert exc.value.status_code == 401


def test_require_instructor_checks_role():
    assert clerk_auth.require_instructor({"public_metadata": {"role": "instructor"}})
    with pytest.raises(HTTPException) as exc:
        clerk_auth.require_instructor({"public_metadata": {"role": "trainee"}})
    assert exc.value.status_code == 403
