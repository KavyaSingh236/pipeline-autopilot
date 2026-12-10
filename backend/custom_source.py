"""Read-only access to a company Postgres database (Neon, Supabase, RDS, any Postgres URL).

Every connection is opened with default_transaction_read_only=on and a statement timeout, and only the queries
below are ever run. Table and column names always come from the database's own catalog, never from the caller.
"""
from __future__ import annotations

import datetime as dt
import decimal
import ipaddress
import uuid
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import asyncpg


MAX_SAMPLE_ROWS = 2000
MAX_COLUMNS = 60
MAX_TABLES = 200
_SYSTEM_SCHEMAS = ("pg_catalog", "information_schema", "pg_toast")
_BLOCKED_HOSTS = {"metadata.google.internal", "metadata", "169.254.169.254"}


def _clean_url(url: str) -> str:
    """asyncpg does not understand channel_binding (Neon adds it); drop it."""
    parsed = urlparse(url)
    query = [(k, v) for k, v in parse_qsl(parsed.query) if k != "channel_binding"]
    return urlunparse(parsed._replace(query=urlencode(query)))


class SourceError(Exception):
    """A problem the user can act on (bad URL, wrong password, table missing). Never contains the password."""


def validate_url(url: str) -> str:
    url = (url or "").strip()
    u = urlparse(url)
    if u.scheme not in ("postgres", "postgresql"):
        raise SourceError("Use a Postgres connection string that starts with postgresql://")
    if not u.hostname:
        raise SourceError("The connection string has no host name.")
    host = u.hostname.lower()
    blocked = host in _BLOCKED_HOSTS
    try:
        ip = ipaddress.ip_address(host)
        blocked = blocked or ip.is_link_local or ip.is_multicast or ip.is_unspecified
    except ValueError:
        pass
    if blocked:
        raise SourceError("That host is not allowed.")
    return url


async def connect(url: str) -> asyncpg.Connection:
    url = validate_url(url)
    try:
        return await asyncpg.connect(
            _clean_url(url), timeout=10,
            server_settings={"default_transaction_read_only": "on", "statement_timeout": "15000",
                             "application_name": "pipeline-autopilot-readonly"})
    except asyncpg.InvalidPasswordError:
        raise SourceError("The database rejected the user name or password.") from None
    except asyncpg.InvalidCatalogNameError:
        raise SourceError("That database name does not exist on the server.") from None
    except (OSError, TimeoutError):
        raise SourceError("Could not reach the database server (host, port or firewall).") from None
    except Exception as exc:  # never echo the raw message: it can contain parts of the connection string
        raise SourceError(f"Could not connect ({type(exc).__name__}).") from None


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _plain(value):
    """JSON-safe, text-friendly value (Decimal -> float, dates -> ISO text, bytes/uuid -> text)."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, (uuid.UUID, bytes, bytearray, memoryview)):
        return str(value) if isinstance(value, uuid.UUID) else bytes(value).hex()[:64]
    if isinstance(value, (list, tuple, dict)):
        return str(value)[:500]
    return str(value)[:500]


async def list_tables(url: str) -> list[dict]:
    conn = await connect(url)
    try:
        cols = await conn.fetch(
            """SELECT c.table_schema, c.table_name, c.column_name, c.data_type, c.ordinal_position
               FROM information_schema.columns c
               JOIN information_schema.tables t ON t.table_schema=c.table_schema AND t.table_name=c.table_name
               WHERE t.table_type IN ('BASE TABLE','VIEW') AND c.table_schema <> ALL($1::text[]) AND c.table_schema NOT LIKE 'pg\\_%'
               ORDER BY c.table_schema, c.table_name, c.ordinal_position""", list(_SYSTEM_SCHEMAS))
        est = {(r["s"], r["t"]): r["n"] for r in await conn.fetch(
            "SELECT n.nspname s, c.relname t, c.reltuples::bigint n FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relkind IN ('r','m','p')")}
    except SourceError:
        raise
    except Exception as exc:
        raise SourceError(f"Could not read the table list ({type(exc).__name__}).") from None
    finally:
        await conn.close()
    tables: dict[tuple, dict] = {}
    for r in cols:
        key = (r["table_schema"], r["table_name"])
        if key not in tables and len(tables) >= MAX_TABLES:
            continue
        t = tables.setdefault(key, {"schema": key[0], "table": key[1], "columns": [], "estimated_rows": max(0, est.get(key, 0))})
        if len(t["columns"]) < MAX_COLUMNS:
            t["columns"].append({"name": r["column_name"], "type": r["data_type"]})
    return list(tables.values())


async def fetch_sample(url: str, schema: str, table: str, limit: int = MAX_SAMPLE_ROWS) -> tuple[list[dict], list[dict]]:
    """Returns (rows, columns). The table must exist in the catalog; identifiers are quoted from catalog names."""
    limit = max(1, min(int(limit), MAX_SAMPLE_ROWS))
    conn = await connect(url)
    try:
        columns = [{"name": r["column_name"], "type": r["data_type"]} for r in await conn.fetch(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema=$1 AND table_name=$2 ORDER BY ordinal_position",
            schema, table)][:MAX_COLUMNS]
        if not columns:
            raise SourceError("That table was not found (or this user cannot see it).")
        select = ", ".join(_quote(c["name"]) for c in columns)
        records = await conn.fetch(f"SELECT {select} FROM {_quote(schema)}.{_quote(table)} LIMIT {limit}")
    except SourceError:
        raise
    except Exception as exc:
        raise SourceError(f"Could not read the table ({type(exc).__name__}).") from None
    finally:
        await conn.close()
    return [{k: _plain(v) for k, v in dict(r).items()} for r in records], columns
