"""Database settings: which database the pipeline monitors. Default is the Google Trends demo (BigQuery).

A company Postgres connection string is stored encrypted (Fernet) in public.app_settings and is never logged,
returned by the API or sent to an AI model. The monitored database is only ever read.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
from urllib.parse import urlparse

from cryptography.fernet import Fernet, InvalidToken

import db

_state: dict = {"mode": "trends", "url": None, "schema": None, "table": None}


def _fernet() -> Fernet:
    secret = os.getenv("SETTINGS_SECRET") or os.getenv("AUTH_SECRET")
    if not secret:
        raise RuntimeError("Set SETTINGS_SECRET (or AUTH_SECRET) before saving a database connection: it encrypts the stored password.")
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(secret.encode()).digest()))


def encrypt(value: str) -> str:
    return _fernet().encrypt(value.encode()).decode()


def decrypt(value: str) -> str | None:
    try:
        return _fernet().decrypt(value.encode()).decode()
    except (InvalidToken, RuntimeError):
        return None


def mode() -> str:
    return _state["mode"]


def is_custom() -> bool:
    return _state["mode"] == "custom" and bool(_state["url"]) and bool(_state["table"])


def source() -> dict:
    """Connection details for the monitored database (internal use only: contains the password)."""
    return dict(_state)


def describe_url(url: str) -> dict:
    u = urlparse(url)
    return {"host": u.hostname or "", "port": u.port or 5432, "database": (u.path or "/").lstrip("/"), "user": u.username or ""}


def relabel_pipeline(item: dict) -> dict:
    """In company-database mode, replace the demo wording on the ingest stage."""
    if is_custom() and item.get("dag_id") == "ingest_dag":
        item = dict(item)
        item["name"] = "Ingest · Your database (read-only)"
        item["description"] = ("Reads a bounded, read-only sample from your Postgres table into bronze, "
                               "validates it and invokes AI recovery when something is wrong.")
    elif is_custom() and item.get("dag_id") == "transform_dag":
        item = dict(item)
        item["description"] = "AI-written SQL builds silver and gold from your data; fixed SQL is the labelled fallback."
    return item


def public_status() -> dict:
    """What the UI may see: never the password or the full connection string."""
    out = {"mode": _state["mode"], "active": is_custom(), "schema": _state["schema"], "table": _state["table"], "connection": None}
    if _state["url"]:
        out["connection"] = describe_url(_state["url"])
    return out


async def _put(conn, key: str, value: str) -> None:
    await conn.execute(
        "INSERT INTO public.app_settings(key,value,updated_at) VALUES($1,$2,now()) "
        "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=now()", key, value)


async def load() -> None:
    """Called at startup: restore the saved choice (falls back to the Google Trends demo if it cannot be read)."""
    pool = await db.get_pool()
    async with pool.acquire() as conn:
        rows = {r["key"]: r["value"] for r in await conn.fetch("SELECT key,value FROM public.app_settings WHERE key LIKE 'db_%'")}
    url = decrypt(rows["db_url_enc"]) if rows.get("db_url_enc") else None
    if rows.get("db_mode") == "custom" and url and rows.get("db_table"):
        _state.update(mode="custom", url=url, schema=rows.get("db_schema") or "public", table=rows["db_table"])
    else:
        _state.update(mode="trends", url=None, schema=None, table=None)


async def save_custom(url: str, schema: str, table: str) -> None:
    enc = encrypt(url)  # raises if no secret is configured: nothing is stored unencrypted
    pool = await db.get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await _put(conn, "db_url_enc", enc)
            await _put(conn, "db_schema", schema)
            await _put(conn, "db_table", table)
            await _put(conn, "db_mode", "custom")
            await conn.execute("DELETE FROM public.app_settings WHERE key='custom_baseline'")
            await conn.execute("DELETE FROM custom.layer_rows")
    _state.update(mode="custom", url=url, schema=schema, table=table)


async def reset_to_trends() -> None:
    pool = await db.get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("DELETE FROM public.app_settings WHERE key LIKE 'db_%' OR key='custom_baseline'")
            await conn.execute("DELETE FROM custom.layer_rows")
    _state.update(mode="trends", url=None, schema=None, table=None)


async def get_json(key: str):
    pool = await db.get_pool()
    async with pool.acquire() as conn:
        v = await conn.fetchval("SELECT value FROM public.app_settings WHERE key=$1", key)
    return json.loads(v) if v else None


async def set_json(key: str, value) -> None:
    pool = await db.get_pool()
    async with pool.acquire() as conn:
        await _put(conn, key, json.dumps(value, default=str))
