"""Tests for the MediSlot API Gateway TOKEN authorizer.

Expected behaviour:
  * valid token, right role           -> Allow policy with userId / role / jti context
  * any bad / expired / revoked token  -> Deny policy, NO exception (so Lambda "Errors" is not incremented)
  * SSM or DynamoDB failure            -> exception (a real error that should trigger the alarm)
"""
import os
import secrets
import sys
import time

import jwt
import pytest

os.environ.setdefault("AWS_DEFAULT_REGION", "ap-south-1")
os.environ.setdefault("ENVIRONMENT", "dev")

SECRET = secrets.token_hex(32)  # random per test run: nothing secret-looking is committed
ACCOUNT_ARN = "arn:aws:execute-api:ap-south-1:123456789012:abc/dev"


# Same import style as the rest of the suite: lambdas/ (for common.py) and lambdas/authorizer/ on sys.path.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lambdas"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lambdas", "authorizer"))
import lambda_function as authorizer  # noqa: E402


# --------------------------------------------------------------------------- helpers
class FakeAuthTable:
    def __init__(self, items=None, fail=False):
        self.items = items or {}
        self.fail = fail
        self.calls = []

    def get_item(self, Key):
        self.calls.append(Key)
        if self.fail:
            raise RuntimeError("DynamoDB unavailable")
        item = self.items.get((Key["token_key"], Key["token_type"]))
        return {"Item": item} if item else {}


def setup(monkeypatch, denied=False, denylist_expires_in=3600, ddb_fail=False, ssm_fail=False):
    def fake_get_param(name, decrypt=False):
        if ssm_fail:
            raise RuntimeError("SSM unavailable")
        assert name == "/medislot/dev/auth/jwt-secret"
        assert decrypt is True
        return SECRET

    items = {}
    if denied:
        items[("JTI#jti-1", "DENYLIST")] = {"expires_at": int(time.time()) + denylist_expires_in}
    table = FakeAuthTable(items, fail=ddb_fail)
    monkeypatch.setenv("ENVIRONMENT", "dev")
    monkeypatch.setattr(authorizer, "get_param", fake_get_param)
    monkeypatch.setattr(authorizer, "auth_table", lambda: table)
    return table


def token(secret=SECRET, algorithm="HS256", drop=(), **overrides):
    now = int(time.time())
    claims = {
        "iss": "medislot",
        "aud": "medislot-api",
        "sub": "42",
        "jti": "jti-1",
        "role": "PATIENT",
        "iat": now,
        "exp": now + 900,
    }
    claims.update(overrides)
    for name in drop:
        claims.pop(name, None)
    return jwt.encode(claims, secret, algorithm=algorithm)


def arn(method="GET", path="patient"):
    return f"{ACCOUNT_ARN}/{method}/{path}"


def event(tok, method_arn=None, bearer=True):
    value = tok if tok is None or not bearer else f"Bearer {tok}"
    return {"type": "TOKEN", "authorizationToken": value, "methodArn": method_arn or arn()}


def effect(result):
    return result["policyDocument"]["Statement"][0]["Effect"]


def assert_denied(result, method_arn=None):
    assert effect(result) == "Deny"
    assert result["policyDocument"]["Statement"][0]["Resource"] == (method_arn or arn())
    assert "context" not in result  # never pass userId / role downstream on a denied request


# --------------------------------------------------------------------------- allowed
def test_valid_patient_token_allowed(monkeypatch):
    setup(monkeypatch)
    r = authorizer.handler(event(token()), None)
    assert effect(r) == "Allow"
    assert r["principalId"] == "42"
    assert r["policyDocument"]["Statement"][0]["Resource"] == arn()
    assert r["context"] == {"userId": "42", "role": "PATIENT", "jti": "jti-1"}


def test_valid_doctor_token_allowed_on_doctor_route(monkeypatch):
    setup(monkeypatch)
    a = arn("GET", "doctor/schedule")
    r = authorizer.handler(event(token(role="DOCTOR"), a), None)
    assert effect(r) == "Allow"
    assert r["context"]["role"] == "DOCTOR"


def test_token_without_bearer_prefix_allowed(monkeypatch):
    setup(monkeypatch)
    r = authorizer.handler(event(token(), bearer=False), None)
    assert effect(r) == "Allow"


def test_lowercase_bearer_prefix_allowed(monkeypatch):
    setup(monkeypatch)
    r = authorizer.handler({"authorizationToken": "bearer " + token(), "methodArn": arn()}, None)
    assert effect(r) == "Allow"


def test_patient_can_use_plural_doctors_routes(monkeypatch):
    """Patients search for doctors, so /doctors/... must NOT be treated as a doctor-only route."""
    setup(monkeypatch)
    for path in ("doctors/search", "doctors/filters"):
        a = arn("GET", path)
        assert effect(authorizer.handler(event(token(role="PATIENT"), a), None)) == "Allow"


def test_expired_denylist_entry_does_not_block(monkeypatch):
    setup(monkeypatch, denied=True, denylist_expires_in=-10)
    assert effect(authorizer.handler(event(token()), None)) == "Allow"


# --------------------------------------------------------------------------- denied (no exception)
def test_missing_token_unauthorized(monkeypatch):
    table = setup(monkeypatch)
    assert_denied(authorizer.handler({"methodArn": arn()}, None))
    assert_denied(authorizer.handler(event(None), None))
    assert_denied(authorizer.handler(event("", bearer=False), None))
    assert_denied(authorizer.handler(event("Bearer    ", bearer=False), None))
    assert table.calls == []


def test_garbage_token_unauthorized(monkeypatch):
    setup(monkeypatch)
    assert_denied(authorizer.handler(event("not-a-jwt"), None))


def test_tampered_token_unauthorized(monkeypatch):
    setup(monkeypatch)
    t = token()
    assert_denied(authorizer.handler(event(t[:-2] + "xx"), None))


def test_wrong_secret_unauthorized(monkeypatch):
    setup(monkeypatch)
    other = secrets.token_hex(32)
    assert_denied(authorizer.handler(event(token(secret=other)), None))


def test_alg_none_unauthorized(monkeypatch):
    setup(monkeypatch)
    unsigned = jwt.encode(jwt.decode(token(), options={"verify_signature": False}), None, algorithm="none")
    assert_denied(authorizer.handler(event(unsigned), None))


def test_expired_token_unauthorized(monkeypatch):
    table = setup(monkeypatch)
    now = int(time.time())
    assert_denied(authorizer.handler(event(token(iat=now - 120, exp=now - 60)), None))
    assert table.calls == []


def test_revoked_token_unauthorized(monkeypatch):
    table = setup(monkeypatch, denied=True)
    assert_denied(authorizer.handler(event(token()), None))
    assert table.calls == [{"token_key": "JTI#jti-1", "token_type": "DENYLIST"}]


def test_wrong_issuer_unauthorized(monkeypatch):
    setup(monkeypatch)
    assert_denied(authorizer.handler(event(token(iss="someone-else")), None))


def test_wrong_audience_unauthorized(monkeypatch):
    setup(monkeypatch)
    assert_denied(authorizer.handler(event(token(aud="other-api")), None))


@pytest.mark.parametrize("claim", ["exp", "iat", "sub", "jti", "role"])
def test_missing_required_claim_unauthorized(monkeypatch, claim):
    setup(monkeypatch)
    assert_denied(authorizer.handler(event(token(drop=(claim,))), None))


def test_unknown_role_unauthorized(monkeypatch):
    setup(monkeypatch)
    assert_denied(authorizer.handler(event(token(role="ADMIN")), None))


def test_patient_on_doctor_route_forbidden(monkeypatch):
    setup(monkeypatch)
    a = arn("GET", "doctor/schedule")
    r = authorizer.handler(event(token(role="PATIENT"), a), None)
    assert_denied(r, a)
    assert r["principalId"] == "forbidden"


def test_doctor_on_patient_route_forbidden(monkeypatch):
    setup(monkeypatch)
    a = arn("GET", "patient")
    r = authorizer.handler(event(token(role="DOCTOR"), a), None)
    assert_denied(r, a)
    assert r["principalId"] == "forbidden"


def test_rejection_is_logged_with_reason_but_not_the_token(monkeypatch, caplog):
    setup(monkeypatch)
    t = token()
    now = int(time.time())
    expired = token(iat=now - 120, exp=now - 60)
    with caplog.at_level("WARNING"):
        authorizer.handler(event(expired), None)
    text = caplog.text
    assert "authorization_rejected" in text
    assert "ExpiredSignatureError" in text
    assert expired not in text and t not in text


# --------------------------------------------------------------------------- real failures still raise (alarm)
def test_ssm_failure_raises(monkeypatch):
    setup(monkeypatch, ssm_fail=True)
    with pytest.raises(RuntimeError, match="SSM unavailable"):
        authorizer.handler(event(token()), None)


def test_dynamodb_failure_raises(monkeypatch):
    setup(monkeypatch, ddb_fail=True)
    with pytest.raises(RuntimeError, match="DynamoDB unavailable"):
        authorizer.handler(event(token()), None)