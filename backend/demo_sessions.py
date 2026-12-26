import asyncio
import base64
import hashlib
import ipaddress
import json
import os
import re
import secrets
import socket
import time
from collections import deque
from datetime import datetime, timezone
from io import BytesIO
from urllib.parse import unquote, urlsplit

import psycopg
from cryptography.fernet import Fernet, InvalidToken
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from psycopg import sql
from psycopg.rows import dict_row
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from redis.exceptions import RedisError
from reportlab.pdfgen.canvas import Canvas

import db
import settings_store

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
TTL = 1800
local = {}
attempts = deque()
slots = asyncio.Semaphore(4)
store = None


def client():
    global store
    url = os.getenv("UPSTASH_REDIS_URL")
    if url and store is None:
        if not url.startswith("rediss://") or "?" in url:
            raise HTTPException(503, "Session storage unavailable.")
        store = Redis.from_url(url, ssl_cert_reqs="required", ssl_check_hostname=True,
                               socket_connect_timeout=4, socket_timeout=4)
    return store


async def close():
    global store
    if store is not None:
        await store.aclose()
        store = None
    local.clear()


def cipher():
    secret = os.getenv("AUTH_SECRET") or os.getenv("SETTINGS_SECRET")
    if not secret:
        raise HTTPException(503, "Session encryption unavailable.")
    key = hashlib.sha256(b"pipeline:visitor:v1:" + secret.encode()).digest()
    return Fernet(base64.urlsafe_b64encode(key))


def key_for(token):
    return "pa:visitor:" + hashlib.sha256(token.encode()).hexdigest()


async def revoke(token):
    if token:
        key = key_for(token)
        if client() is not None:
            await store.delete(key)
        else:
            local.pop(key, None)


async def write(token, state, refresh=False):
    key = key_for(token)
    encrypted = cipher().encrypt(json.dumps([key, state]).encode())
    if client() is not None:
        if refresh:
            if not await store.set(key, encrypted, xx=True, keepttl=True):
                raise HTTPException(410, "Session expired.")
        else:
            await store.set(key, encrypted, ex=TTL)
    else:
        if refresh and key not in local:
            raise HTTPException(410, "Session expired.")
        if not refresh:
            if len(local) >= 300:
                raise HTTPException(429, "Session capacity reached.")
            asyncio.get_running_loop().call_later(TTL, local.pop, key, None)
        local[key] = encrypted


async def read(token):
    if not token:
        return None
    key = key_for(token)
    value = await store.get(key) if client() is not None else local.get(key)
    if value:
        try:
            bound, state = json.loads(cipher().decrypt(value, ttl=TTL))
            if bound == key and state["expires"] > time.time():
                return state
        except InvalidToken:
            pass
    raise HTTPException(410, "Session expired.")


@app.exception_handler(RedisError)
async def unavailable(request, exc):
    return JSONResponse({"detail":"Session service unavailable."}, status_code=503)


@app.exception_handler(RequestValidationError)
async def invalid(request, exc):
    return JSONResponse({"detail":"Check the connection details."}, status_code=400)


@app.middleware("http")
async def no_cache(request: Request, call_next):
    response = await call_next(request)
    response.headers["Cache-Control"] = "private, no-store"
    return response


class Connection(BaseModel):
    url: str = Field(min_length=1, max_length=4096)


class Selection(Connection):
    schema_name: str = Field(min_length=1, max_length=63)
    table: str = Field(min_length=1, max_length=63)


def limit():
    now = time.monotonic()
    while attempts and attempts[0] < now - 60:
        attempts.popleft()
    if len(attempts) >= 40:
        raise HTTPException(429, "Too many connection attempts. Try again shortly.")
    attempts.append(now)


async def connection(raw):
    u = urlsplit(raw.strip())
    host, port = u.hostname or "", u.port or 5432
    if (u.scheme not in ("postgres", "postgresql") or not u.username or not u.password
            or not re.fullmatch(r"[a-z0-9.-]+", host) or u.fragment or len(u.path) < 2):
        raise ValueError()
    hosts = {v.strip().lower() for v in os.getenv("DEMO_DB_HOSTS", "").split(",") if v.strip()}
    allowed = f"{host}:{port}" in hosts if hosts else (
        host.endswith((".neon.tech", ".supabase.co", ".supabase.com", ".rds.amazonaws.com", ".render.com"))
        and port in (5432, 6543))
    if not allowed:
        raise HTTPException(403, "Use an approved PostgreSQL host and port.")
    addresses = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    ips = [ipaddress.ip_address(a[4][0]) for a in addresses]
    if not ips or any(not ip.is_global or ip.is_multicast for ip in ips):
        raise ValueError()
    user, password, database = (unquote(v) for v in (u.username, u.password, u.path[1:]))
    if any("\x00" in v for v in (user,password,database)):
        raise ValueError()
    return dict(host=host, hostaddr=str(min(ips, key=lambda a:a.version)), port=port, user=user,
                password=password, dbname=database, sslmode="verify-full", sslrootcert="system",
                gssencmode="disable", connect_timeout=7, row_factory=dict_row)


async def query(raw, schema=None, table=None):
    try:
        async with asyncio.timeout(15), slots:
            options = await connection(raw)
            async with await psycopg.AsyncConnection.connect(**options) as conn:
                await conn.execute("SET TRANSACTION READ ONLY")
                await conn.execute("SET LOCAL statement_timeout = '5s'")
                await conn.execute("SET LOCAL search_path = pg_catalog")
                cursor = await conn.execute("""
                    SELECT n.nspname AS schema_name, c.relname AS table_name,
                           greatest(c.reltuples,0)::bigint AS estimate, a.attname AS col
                    FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
                    JOIN pg_attribute a ON c.oid=a.attrelid
                    WHERE c.relkind IN ('r','p') AND a.attnum>0 AND NOT a.attisdropped
                    AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
                    AND has_schema_privilege(n.oid,'USAGE') AND has_table_privilege(c.oid,'SELECT')
                    ORDER BY 1,2,a.attnum LIMIT 4000""")
                tables = {}
                for row in await cursor.fetchall():
                    name = row["col"]
                    if re.search("password|passwd|secret|token|credential|api_key|auth|hash", name, re.I):
                        continue
                    pair = row["schema_name"], row["table_name"]
                    t = tables.setdefault(pair, dict(schema=pair[0], table=pair[1],
                        estimated_rows=row["estimate"], columns=[]))
                    if len(t["columns"]) < 16:
                        t["columns"].append({"name":name})
                if table is None:
                    return {"connection":{"host":options["host"], "database":options["dbname"]},
                            "tables":list(tables.values())[:200]}
                selected = tables.get((schema,table))
                if not selected:
                    raise HTTPException(400, "Choose an accessible table from the list.")
                fields = sql.SQL(", ").join(sql.SQL("left({}::text, 200) AS {}").format(
                    sql.Identifier(c["name"]), sql.Identifier(c["name"])) for c in selected["columns"])
                stmt = sql.SQL("SELECT {} FROM {} LIMIT 100").format(fields,sql.Identifier(schema,table))
                rows = await (await conn.execute(stmt)).fetchall()
                if not rows:
                    raise HTTPException(400,"Choose a nonempty table.")
                return rows
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(400, "Could not read PostgreSQL. Check the URL, TLS and read permissions.") from None


async def run(state):
    start = time.time()
    rows = await query(state["url"], state["schema"], state["table"])
    names = list(rows[0])
    clean = list(dict.fromkeys(tuple(v.strip() if isinstance(v,str) else v for v in row.values()) for row in rows))
    silver = [dict(zip(names,row)) for row in clean]
    gold = []
    for name in names:
        values = [r[name] for r in silver if r[name] is not None]
        gold.append(dict(column_name=name, non_null=len(values), nulls=len(silver)-len(values),
                         distinct_values=len(set(values))))
    layers = {"bronze":rows, "silver":silver, "gold":gold}
    state.update(counts={k:len(v) for k,v in layers.items()}, samples={k:v[:5] for k,v in layers.items()},
                 started_at=datetime.fromtimestamp(start,timezone.utc).isoformat(),
                 duration_ms=round((time.time()-start)*1000), refreshed=time.time(), runs=state.get("runs",0)+1)
    state.pop("error",None)


def status(state):
    if not state:
        return {"active":False, "mode":"trends"}
    u = urlsplit(state["url"])
    return dict(active=True, mode="custom", schema=state["schema"], table=state["table"],
                connection={"host":u.hostname, "database":unquote(u.path[1:])}, counts=state["counts"],
                remaining=max(0,state["expires"]-time.time()), error=state.get("error"))


@app.get("/settings/database")
async def current(x_demo_session: str = Header("")):
    state = await read(x_demo_session)
    if state and time.time()-state["refreshed"] >= 90:
        try:
            await run(state)
        except HTTPException:
            state.update(error="Refresh failed. Showing the last successful sample.", refreshed=time.time())
        await write(x_demo_session,state,True)
    return status(state)


@app.post("/settings/database/test")
async def test(body: Connection):
    limit()
    return await query(body.url)


@app.post("/settings/database/save")
async def save(body: Selection, x_demo_session: str = Header("")):
    limit()
    state = dict(url=body.url, schema=body.schema_name, table=body.table)
    await run(state)
    state["expires"] = time.time()+TTL
    token = secrets.token_urlsafe(32)
    await write(token,state)
    await revoke(x_demo_session)
    return dict(status(state), session=token)


@app.post("/settings/database/reset")
async def reset(x_demo_session: str = Header("")):
    await revoke(x_demo_session)
    return status(None)


def require_trends():
    if settings_store.is_custom():
        raise HTTPException(403, "The shared company source is private.")


def activity(state):
    samples = dict(state["samples"], source=state["samples"]["bronze"])
    counts = dict(state["counts"], source=state["counts"]["bronze"], validate=state["counts"]["silver"])
    messages = {"source":"Read a bounded PostgreSQL sample", "bronze":"Loaded the session sample",
                "silver":"Trimmed text and removed duplicates", "gold":"Summarized columns",
                "validate":"Checked the resulting counts"}
    events = [dict(stage=k, message=v, status="completed", time=state["started_at"], rows=counts[k])
              for k,v in messages.items()]
    if state.get("error"):
        events.append(dict(stage="source", message=state["error"], status="failed", time=state["started_at"]))
    return dict(status="stale" if state.get("error") else "completed", started_at=state["started_at"],
                duration_ms=state["duration_ms"], samples=samples, events=events,
                stages={e["stage"]:e["status"] for e in events})


def report(state):
    stream = BytesIO()
    pdf = Canvas(stream)
    pdf.setFont("Helvetica-Bold",18)
    pdf.drawString(48,775,"Pipeline Autopilot | Session report")
    pdf.setFont("Helvetica",12)
    lines = [f"Read-only sample: {state['schema']}.{state['table']}", state["started_at"],
             f"Successful runs: {state['runs']}", *[f"{k.title()} rows: {v}" for k,v in state["counts"].items()],
             state.get("error","Column summary")]
    lines.extend(f"{r['column_name']}: {r['non_null']} present, {r['nulls']} missing, {r['distinct_values']} distinct"
                 for r in state["samples"]["gold"])
    for i,line in enumerate(lines):
        pdf.drawString(48,735-i*23,line[:85])
    pdf.save()
    return Response(stream.getvalue(),media_type="application/pdf")


def bind(pipelines, audit, lineage, preview, etl, instant, alerts):
    @app.get("/pipelines")
    async def list_public(x_demo_session: str = Header("")):
        s = await read(x_demo_session)
        if s:
            return [dict(id=p["id"], dag_id=p["dag_id"], status="stale" if s.get("error") else "healthy",
                         total_runs=s["runs"],last_run=dict(rows_processed=s["counts"]["bronze"],
                         rows_quarantined=0,started_at=s["started_at"])) for p in db.PIPELINES]
        require_trends()
        return [{k:p.get(k) for k in ("id","dag_id","status","total_runs","last_run")} for p in await pipelines()]

    @app.get("/audit")
    async def audit_public(since: str | None = None, until: str | None = None, x_demo_session: str = Header("")):
        if await read(x_demo_session):
            return []
        require_trends()
        rows = await audit(None,None,since,until)
        fields = ("id","pipeline_id","error_type","status","created_at","resolved_at","origin","rows_affected")
        return [{k:r.get(k) for k in fields} for r in rows]

    @app.get("/pipelines/{pipeline_id}/lineage")
    async def flow(pipeline_id: str, x_demo_session: str = Header("")):
        s = await read(x_demo_session)
        if s:
            return {"nodes":[dict(id=n,rows=s["counts"][layer]) for n,layer in
                    [("b_trends","bronze"),("s_trends","silver"),("g_terms","gold")]]}
        require_trends()
        result = await lineage(pipeline_id)
        require_trends()
        return {"nodes":[dict(id=n["id"],rows=n["rows"]) for n in result["nodes"]]}

    @app.get("/data-flow/preview")
    async def rows(layer: str, x_demo_session: str = Header("")):
        s = await read(x_demo_session)
        if s:
            key = {"source":"bronze","gold_terms":"gold"}.get(layer,layer)
            if key not in s["samples"]:
                raise HTTPException(400,"Unknown layer.")
            return dict(table=f"{s['schema']}.{s['table']} · {layer}",row_count=s["counts"][key],rows=s["samples"][key])
        require_trends()
        result = await preview(layer)
        fields = {"term","region","rank","score","week","refresh_date","regions","avg_rank","best_rank","top_term","region_id"}
        result["rows"] = [{k:v for k,v in row.items() if k in fields} for row in result["rows"]]
        return result

    @app.get("/etl/activity")
    async def events(x_demo_session: str = Header("")):
        s = await read(x_demo_session)
        if s:
            return activity(s)
        require_trends()
        run = await etl()
        if run.get("private"):
            return {}
        for e in run.get("events",[]):
            if e.get("status") == "failed":
                e["message"] = "Stage failed. Details are available to the administrator."
        return run

    @app.get("/reports/instant")
    async def pdf(x_demo_session: str = Header("")):
        limit_report()
        s = await read(x_demo_session)
        if s:
            return report(s)
        require_trends()
        return await instant()

    @app.get("/alerts/status")
    async def weekly():
        return await alerts()


reports = deque()


def limit_report():
    now = time.monotonic()
    while reports and reports[0] < now-60:
        reports.popleft()
    if len(reports) >= 12:
        raise HTTPException(429,"Please try again later.")
    reports.append(now)
