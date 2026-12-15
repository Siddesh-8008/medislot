import os, time, jwt
from common import get_param, auth_table, emit, instrument
 
 
def _policy(principal_id, effect, resource, context=None):
    doc = {
        "principalId": principal_id,
        "policyDocument": {
            "Version": "2012-10-17",
            "Statement": [{"Action": "execute-api:Invoke", "Effect": effect, "Resource": resource}],
        },
    }
    if context:
        doc["context"] = context
    return doc
 
 
def _deny(method_arn, cid, reason):
    # Expected rejection: return a Deny policy instead of raising, so Lambda "Errors" is NOT incremented.
    # `reason` is only the error type (e.g. ExpiredSignatureError), never the token itself.
    emit("warning", "authorization_rejected", cid, reason=reason)
    return _policy("unauthorized", "Deny", method_arn)
 
 
@instrument("authorizer")
def handler(event, context):
    method_arn = event.get("methodArn", "*")
    token = (event.get("authorizationToken") or "").strip()
    cid = (event.get("headers") or {}).get("x-correlation-id")
    if token.lower().startswith("bearer "):
        token = token[7:].strip()
    if not token:
        return _deny(method_arn, cid, "missing")
 
    env = os.environ.get("ENVIRONMENT", "dev")
    # Infrastructure call kept OUTSIDE any try/except: if SSM fails, the Lambda errors and the alarm fires.
    signing_secret = get_param(f"/medislot/{env}/auth/jwt-secret", True)
 
    # Only token problems are treated as "unauthorized".
    try:
        claims = jwt.decode(
            token, signing_secret, algorithms=["HS256"], issuer="medislot", audience="medislot-api",
            options={"require": ["exp", "iat", "sub", "jti", "role"]},
        )
    except jwt.InvalidTokenError as exc:  # expired, bad signature, malformed, missing claim, wrong iss/aud
        return _deny(method_arn, cid, type(exc).__name__)
 
    if claims["role"] not in ("PATIENT", "DOCTOR"):
        return _deny(method_arn, cid, "bad_role")
 
    # Enforce route role from the invoked resource path, not from client input. (Unchanged on purpose.)
    arn_parts = method_arn.split("/")
    route = "/".join(arn_parts[2:]) if len(arn_parts) > 2 else ""
    expected = "DOCTOR" if "/doctor/" in ("/" + route + "/") else ("PATIENT" if "/patient/" in ("/" + route + "/") else None)
    if expected and claims["role"] != expected:
        emit("warning", "authorization_wrong_role", cid)
        return _policy("forbidden", "Deny", method_arn)
 
    now = int(time.time())
    if int(claims["exp"]) <= now:
        return _deny(method_arn, cid, "expired")
 
    # Infrastructure call kept OUTSIDE any try/except: a DynamoDB failure is a real error and should alarm.
    key = "JTI#" + str(claims["jti"])
    item = auth_table().get_item(Key={"token_key": key, "token_type": "DENYLIST"}).get("Item")
    if item and int(item.get("expires_at", 0)) > now:
        return _deny(method_arn, cid, "revoked")
 
    return _policy(
        str(claims["sub"]), "Allow", method_arn,
        context={"userId": str(claims["sub"]), "role": claims["role"], "jti": str(claims["jti"])},
    )