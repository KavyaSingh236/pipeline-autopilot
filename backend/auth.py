"""Sign-in for the dashboard: one admin account from environment variables, short-lived signed tokens.

No passwords are stored. ADMIN_EMAIL / ADMIN_PASSWORD come from the environment; the token is an HMAC-SHA256
signed JWT (HS256) using AUTH_SECRET. Login and company-password attempts are rate limited per client.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import time

from fastapi import Header, HTTPException, Request, WebSocket

TOKEN_SECONDS = int(os.getenv("AUTH_TOKEN_HOURS", "12")) * 3600
_MAX_FAILS, _WINDOW = 5, 600  # 5 failed attempts per 10 minutes per client
_fails: dict[str, list[float]] = {}
_runtime_secret = secrets.token_hex(32)  # used only when AUTH_SECRET is not set (tokens then die on restart)


def _secret() -> bytes:
    return (os.getenv("AUTH_SECRET") or _runtime_secret).encode()


def configured() -> bool:
    return bool(os.getenv("ADMIN_EMAIL", "").strip() and os.getenv("ADMIN_PASSWORD", ""))


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def make_token(email: str, now: float | None = None) -> str:
    now = time.time() if now is None else now
    head = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    body = _b64(json.dumps({"sub": email, "iat": int(now), "exp": int(now) + TOKEN_SECONDS}, separators=(",", ":")).encode())
    sig = _b64(hmac.new(_secret(), f"{head}.{body}".encode(), hashlib.sha256).digest())
    return f"{head}.{body}.{sig}"


def verify_token(token: str | None, now: float | None = None) -> str | None:
    """Returns the e-mail the token was issued to, or None when it is missing, forged or expired."""
    try:
        head, body, sig = (token or "").split(".")
        good = _b64(hmac.new(_secret(), f"{head}.{body}".encode(), hashlib.sha256).digest())
        if not hmac.compare_digest(sig, good):
            return None
        claims = json.loads(_unb64(body))
        if int(claims["exp"]) < (time.time() if now is None else now):
            return None
        return str(claims["sub"])
    except Exception:
        return None


def check_credentials(email: str, password: str) -> bool:
    if not configured():
        return False
    ok_email = hmac.compare_digest((email or "").strip().lower().encode(), os.getenv("ADMIN_EMAIL", "").strip().lower().encode())
    ok_pass = hmac.compare_digest((password or "").encode(), os.getenv("ADMIN_PASSWORD", "").encode())
    return ok_email and ok_pass  # both are always evaluated: no timing hint about which one was wrong


def check_passcode(value: str) -> bool:
    expected = os.getenv("SETTINGS_PASSCODE", "")
    return bool(expected) and hmac.compare_digest((value or "").encode(), expected.encode())


# ---------------------------------------------------------------- rate limiting
def client_key(request: Request | WebSocket, scope: str) -> str:
    fwd = request.headers.get("x-forwarded-for", "")
    host = fwd.split(",")[0].strip() if fwd else (request.client.host if request.client else "unknown")
    return f"{scope}:{host}"


def locked(key: str, now: float | None = None) -> bool:
    now = time.time() if now is None else now
    recent = [t for t in _fails.get(key, []) if now - t < _WINDOW]
    _fails[key] = recent
    return len(recent) >= _MAX_FAILS


def record_failure(key: str, now: float | None = None) -> None:
    _fails.setdefault(key, []).append(time.time() if now is None else now)


def clear_failures(key: str) -> None:
    _fails.pop(key, None)


# ---------------------------------------------------------------- FastAPI dependencies
async def require_user(authorization: str = Header("")) -> str:
    token = authorization[7:] if authorization.lower().startswith("bearer ") else ""
    user = verify_token(token)
    if not user:
        raise HTTPException(status_code=401, detail="Sign in required")
    return user


def ws_user(ws: WebSocket) -> str | None:
    return verify_token(ws.query_params.get("token"))
