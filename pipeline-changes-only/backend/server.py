from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import secrets
import mailer

import structlog
from dotenv import load_dotenv
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Header, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from instant_report import build_instant_pdf
from pydantic import BaseModel
from starlette.middleware.cors import CORSMiddleware

ROOT_DIR = Path(__file__).parent
load_dotenv(ROOT_DIR / ".env")

import agents
import auth
import custom_source
import db
import orchestrator
import settings_store
import etl_activity
import demo_sessions
from error_classifier import ERROR_PLAYBOOK
from ws_manager import manager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

structlog.configure(
    wrapper_class=structlog.make_filtering_bound_logger(logging.INFO)
)

log = structlog.get_logger("pipeline_autopilot")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.init_db()
    await settings_store.load()
    if not auth.configured():
        log.warning("sign_in_not_configured", detail="set ADMIN_EMAIL and ADMIN_PASSWORD")
    orchestrator.start()
    log.info("api_started")

    yield

    await orchestrator.stop()
    await demo_sessions.close()


app = FastAPI(
    title="Pipeline Autopilot API",
    lifespan=lifespan,
)

api = APIRouter(prefix="/api", dependencies=[Depends(auth.require_user)])  # everything here needs a signed-in user
public = APIRouter(prefix="/api")  # only health, login and the token-protected weekly-report trigger


# ------------------------------------------------------------------ sign-in
class LoginBody(BaseModel):
    email: str
    password: str


@public.post("/auth/login")
async def login(body: LoginBody, request: Request):
    if not auth.configured():
        raise HTTPException(status_code=503, detail="Sign-in is not configured on the server (ADMIN_EMAIL and ADMIN_PASSWORD).")
    key = auth.client_key(request, "login")
    if auth.locked(key):
        raise HTTPException(status_code=429, detail="Too many failed attempts. Try again in a few minutes.")
    if not auth.check_credentials(body.email, body.password):
        auth.record_failure(key)
        raise HTTPException(status_code=401, detail="Incorrect e-mail or password")
    auth.clear_failures(key)
    return {"token": auth.make_token(body.email.strip().lower()), "email": body.email.strip().lower(), "expires_in": auth.TOKEN_SECONDS}


@api.get("/auth/me")
async def me(user: str = Depends(auth.require_user)):
    return {"email": user}


# ------------------------------------------------------------------ database settings (guarded by the company password)
class DbTestBody(BaseModel):
    url: str
    passcode: str


class DbSaveBody(DbTestBody):
    schema_name: str
    table: str


class PasscodeBody(BaseModel):
    passcode: str


def _check_passcode(request: Request, passcode: str) -> None:
    if not os.getenv("SETTINGS_PASSCODE"):
        raise HTTPException(status_code=503, detail="The company password is not set on the server (SETTINGS_PASSCODE).")
    key = auth.client_key(request, "passcode")
    if auth.locked(key):
        raise HTTPException(status_code=429, detail="Too many wrong company passwords. Try again in a few minutes.")
    if not auth.check_passcode(passcode):
        auth.record_failure(key)
        log.warning("settings_passcode_rejected")
        raise HTTPException(status_code=403, detail="Wrong company password")
    auth.clear_failures(key)


@api.get("/settings/database")
async def get_database_settings():
    status = settings_store.public_status()
    status["passcode_configured"] = bool(os.getenv("SETTINGS_PASSCODE"))
    status["encryption_configured"] = bool(os.getenv("SETTINGS_SECRET") or os.getenv("AUTH_SECRET"))
    if status["active"]:
        status["counts"] = await settings_store.get_json("custom_counts")
        status["etl"] = await settings_store.get_json("custom_etl")
    return status


@api.post("/settings/database/test")
async def test_database(body: DbTestBody, request: Request):
    _check_passcode(request, body.passcode)
    try:
        tables = await custom_source.list_tables(body.url)
    except custom_source.SourceError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return {"ok": True, "connection": settings_store.describe_url(body.url), "tables": tables}


@api.post("/settings/database/save")
async def save_database(body: DbSaveBody, request: Request):
    _check_passcode(request, body.passcode)
    if not (os.getenv("SETTINGS_SECRET") or os.getenv("AUTH_SECRET")):
        raise HTTPException(status_code=503, detail="Set SETTINGS_SECRET on the server first: it encrypts the stored connection.")
    try:
        tables = await custom_source.list_tables(body.url)
        match = next((t for t in tables if t["schema"] == body.schema_name and t["table"] == body.table), None)
        if not match:
            raise custom_source.SourceError("That table was not found in the database.")
        rows, _ = await custom_source.fetch_sample(body.url, body.schema_name, body.table, limit=5)
        if not rows:
            raise custom_source.SourceError("That table is empty: choose a table that already has data.")
    except custom_source.SourceError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    await settings_store.save_custom(custom_source.validate_url(body.url), body.schema_name, body.table)
    orchestrator.reset_custom_state()
    log.info("database_switched", mode="custom", table=f"{body.schema_name}.{body.table}")
    return settings_store.public_status()


@api.post("/settings/database/reset")
async def reset_database(body: PasscodeBody, request: Request):
    _check_passcode(request, body.passcode)
    await settings_store.reset_to_trends()
    orchestrator.reset_custom_state()
    log.info("database_switched", mode="trends")
    return settings_store.public_status()


@api.get("/etl/activity")
async def get_etl_activity():
    return etl_activity.snapshot()


def require_admin(token: str):
    expected = os.getenv("ADMIN_TOKEN", "")
    if not expected or not secrets.compare_digest(token, expected):
        raise HTTPException(status_code=403, detail="Administrator token required")


class AlertToggle(BaseModel):
    enabled: bool


def _row(row) -> dict | None:
    return dict(row) if row is not None else None


@public.get("/health")
async def health():
    pool = await db.get_pool()

    async with pool.acquire() as conn:
        await conn.fetchval("SELECT 1")

    return {
        "status": "healthy",
        "service": "pipeline-autopilot",
    }


@api.get("/debug")
async def debug():
    return {
        "groq_key_set": bool(os.getenv("GROQ_API_KEY")),
        "groq_model": os.getenv("GROQ_MODEL", "(not set - default llama-3.3-70b-versatile)"),
        "groq": agents.GROQ_STATUS,
        "model_agents": agents.MODEL_STATUS,
        "gemini_key_set": bool(os.getenv("GEMINI_API_KEY")),
        "google_creds_set": bool(os.getenv("GOOGLE_CREDENTIALS_JSON")),
        "alerts_enabled": orchestrator.get_alerts_enabled(),
        **orchestrator.diagnostics(),
    }


@public.get("/")
async def root():
    return {
        "service": "pipeline-autopilot",
        "status": "online",
    }


@api.get("/playbook")
async def get_playbook():
    return ERROR_PLAYBOOK


@api.get("/pipelines")
async def list_pipelines():
    pool = await db.get_pool()

    async with pool.acquire() as conn:
        pipelines = await conn.fetch(
            "SELECT * FROM public.pipelines ORDER BY name"
        )

        result = []

        for pipeline in pipelines:
            last = await conn.fetchrow(
                """
                SELECT
                    status,
                    started_at,
                    finished_at,
                    rows_processed,
                    rows_quarantined,
                    run_id
                FROM public.pipeline_runs
                WHERE dag_id=$1
                ORDER BY started_at DESC
                LIMIT 1
                """,
                pipeline["dag_id"],
            )

            total_runs = await conn.fetchval(
                """
                SELECT count(*)
                FROM public.pipeline_runs
                WHERE dag_id=$1
                """,
                pipeline["dag_id"],
            )

            item = settings_store.relabel_pipeline(dict(pipeline))
            item["last_run"] = _row(last)
            item["total_runs"] = total_runs
            if pipeline["dag_id"] == "trends_validate":
                item["successful_validation_runs"] = await conn.fetchval(
                    "SELECT count(*) FROM public.pipeline_runs WHERE dag_id=$1 AND status='success'", pipeline["dag_id"])

            item["needs_approval"] = False

            result.append(item)

        return result


@api.get("/pipelines/{pipeline_id}")
async def get_pipeline(pipeline_id: str):
    pool = await db.get_pool()

    async with pool.acquire() as conn:
        pipeline = await conn.fetchrow(
            "SELECT * FROM public.pipelines WHERE id=$1",
            pipeline_id,
        )

        if pipeline is None:
            raise HTTPException(
                status_code=404,
                detail="pipeline not found",
            )

        runs = await conn.fetch(
            """
            SELECT *
            FROM public.pipeline_runs
            WHERE dag_id=$1
            ORDER BY started_at DESC
            LIMIT 15
            """,
            pipeline["dag_id"],
        )

        item = settings_store.relabel_pipeline(dict(pipeline))
        item["runs"] = [dict(run) for run in runs]

        return item


@api.get("/pipelines/{pipeline_id}/failures")
async def get_failures(pipeline_id: str):
    pool = await db.get_pool()

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT *
            FROM public.audit_log
            WHERE pipeline_id=$1
              AND status = 'recovery_failed'
            ORDER BY created_at DESC
            """,
            pipeline_id,
        )

        return [dict(row) for row in rows]


@api.get("/audit")
async def get_audit(
    pipeline_id: str | None = Query(None),
    status: str | None = Query(None),
    since: str | None = Query(None),
    until: str | None = Query(None),
):
    pool = await db.get_pool()

    clauses = []
    args = []

    if pipeline_id:
        args.append(pipeline_id)
        clauses.append(f"pipeline_id=${len(args)}")

    if status:
        args.append(status)
        clauses.append(f"status=${len(args)}")

    if since:
        try:
            parsed = datetime.fromisoformat(
                since.replace("Z", "+00:00")
            )
        except ValueError:
            raise HTTPException(
                status_code=400,
                detail="invalid 'since' timestamp",
            )

        args.append(parsed)
        clauses.append(f"created_at >= ${len(args)}")

    if until:
        try:
            parsed = datetime.fromisoformat(until.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                raise ValueError("Timezone required")
        except ValueError:
            raise HTTPException(status_code=400, detail="invalid 'until' timestamp")
        args.append(parsed)
        clauses.append(f"created_at < ${len(args)}")

    where = (
        "WHERE " + " AND ".join(clauses)
        if clauses
        else ""
    )

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f"""
            SELECT *
            FROM public.audit_log
            {where}
            ORDER BY created_at DESC
            LIMIT 500
            """,
            *args,
        )

        return [dict(row) for row in rows]


@api.get("/pipelines/{pipeline_id}/lineage")
async def get_lineage(pipeline_id: str):
    pool = await db.get_pool()

    async with pool.acquire() as conn:
        counts = {}

        for table in [
            "bronze.raw_trends",
            "silver.trends_clean",
            "gold.trending_terms",
            "gold.region_leaders",
        ]:
            try:
                counts[table] = await conn.fetchval(
                    f"SELECT count(*) FROM {table}"
                )
            except Exception:
                counts[table] = 0

        pipeline = await conn.fetchrow(
            "SELECT status FROM public.pipelines WHERE id=$1",
            pipeline_id,
        )

    health = pipeline["status"] if pipeline else "healthy"

    if settings_store.is_custom():
        src = settings_store.source()
        stored = await settings_store.get_json("custom_counts") or {}
        label = f"{src['schema']}.{src['table']}"

        def cnode(node_id, name, layer, x, y, rows):
            return {"id": node_id, "label": name, "rows": rows, "layer": layer, "x": x, "y": y, "health": health if layer != "source" else "healthy"}

        return {"nodes": [cnode("src", label + " (read-only)", "source", 0, 120, 0),
                          cnode("b_trends", "bronze · raw rows", "bronze", 260, 120, stored.get("bronze", 0)),
                          cnode("s_trends", "silver · AI-cleaned", "silver", 540, 120, stored.get("silver", 0)),
                          cnode("g_terms", "gold · AI summary", "gold", 820, 120, stored.get("gold", 0))],
                "edges": [{"source": a, "target": b} for a, b in (("src", "b_trends"), ("b_trends", "s_trends"), ("s_trends", "g_terms"))]}

    def node(
        node_id,
        label,
        table,
        layer,
        x,
        y,
    ):
        return {
            "id": node_id,
            "label": label,
            "rows": counts.get(table, 0),
            "layer": layer,
            "x": x,
            "y": y,
            "health": health if layer != "source" else "healthy",
        }

    nodes = [
        node(
            "src",
            "Google Trends (BigQuery)",
            None,
            "source",
            0,
            120,
        ),
        node(
            "b_trends",
            "bronze.raw_trends",
            "bronze.raw_trends",
            "bronze",
            260,
            120,
        ),
        node(
            "s_trends",
            "silver.trends_clean",
            "silver.trends_clean",
            "silver",
            540,
            120,
        ),
        node(
            "g_terms",
            "gold.trending_terms",
            "gold.trending_terms",
            "gold",
            820,
            40,
        ),
        node(
            "g_region",
            "gold.region_leaders",
            "gold.region_leaders",
            "gold",
            820,
            200,
        ),
    ]

    edges = [
        ["src", "b_trends"],
        ["b_trends", "s_trends"],
        ["s_trends", "g_terms"],
        ["s_trends", "g_region"],
    ]

    return {
        "nodes": nodes,
        "edges": [
            {
                "source": source,
                "target": target,
            }
            for source, target in edges
        ],
    }


@api.get("/data-flow/preview")
async def get_data_flow_preview(layer: str = Query("bronze")):
    """Small, read-only preview of public trend data. Table names are allowlisted."""
    tables = {
        "bronze": "bronze.raw_trends",
        "silver": "silver.trends_clean",
        "gold_terms": "gold.trending_terms",
        "gold_regions": "gold.region_leaders",
    }
    if layer == "source" and settings_store.is_custom():
        src = settings_store.source()
        return {"layer": "source", "table": f"{src['schema']}.{src['table']} (read-only)", "row_count": 0, "rows": [], "available": False}
    if layer == "source":
        return orchestrator.source_preview()
    if settings_store.is_custom():
        src = settings_store.source()
        stored = {"bronze": "bronze", "silver": "silver", "gold_terms": "gold"}
        if layer not in tables:
            raise HTTPException(status_code=400, detail="Unknown data layer")
        name = stored.get(layer)
        if not name:
            return {"layer": layer, "table": "not used for a company database", "row_count": 0, "rows": []}
        pool = await db.get_pool()
        async with pool.acquire() as conn:
            recs = await conn.fetch("SELECT data FROM custom.layer_rows WHERE layer=$1 ORDER BY row_index LIMIT 5", name)
        counts = await settings_store.get_json("custom_counts") or {}
        from fastapi.encoders import jsonable_encoder
        rows = [json.loads(r["data"]) if isinstance(r["data"], str) else r["data"] for r in recs]
        return jsonable_encoder({"layer": layer, "table": f"{src['schema']}.{src['table']} · {name}", "row_count": counts.get(name, len(rows)), "rows": rows})
    if layer not in tables:
        raise HTTPException(status_code=400, detail="Unknown data layer")
    pool = await db.get_pool()
    async with pool.acquire() as conn:
        try:
            rows = await conn.fetch(f"SELECT * FROM {tables[layer]} LIMIT 5")
            count = await conn.fetchval(f"SELECT COUNT(*) FROM {tables[layer]}")
        except Exception:
            log.exception("flow_preview_unavailable", layer=layer)
            raise HTTPException(status_code=503, detail="Data preview temporarily unavailable")
    # Only fields from the public trend dataset are exposed; never return raw
    # database credentials, metadata secrets or private columns.
    from fastapi.encoders import jsonable_encoder
    visible = []
    for record in rows:
        visible.append({k: v for k, v in dict(record).items()
                        if not any(term in k.lower() for term in
                                   ("password", "token", "secret", "credential", "api_key"))})
    return jsonable_encoder({"layer": layer, "table": tables[layer], "row_count": count, "rows": visible})


@api.post("/demo/trigger")
async def demo_trigger(
    error_type: str = Query("row_count_anomaly"),
    x_admin_token: str = Header(""),
):
    require_admin(x_admin_token)
    try:
        return await orchestrator.trigger_demo(error_type)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=str(exc),
        )


@api.get("/alerts/status")
async def get_alert_status():
    pool = await db.get_pool()
    async with pool.acquire() as conn:
        enabled = await conn.fetchval("SELECT enabled FROM public.notification_settings WHERE id=1")
    return {"enabled": bool(enabled), "frequency": "weekly"}


@api.post("/alerts/toggle")
async def toggle_alerts(body: AlertToggle, x_admin_token: str = Header("")):
    require_admin(x_admin_token)
    pool = await db.get_pool()
    async with pool.acquire() as conn:
        await conn.execute("UPDATE public.notification_settings SET enabled=$1 WHERE id=1", body.enabled)
    orchestrator.set_alerts_enabled(body.enabled)
    return {"enabled": body.enabled, "frequency": "weekly"}


@api.get("/reports/instant")
async def instant_report():
    """Generate and download a factual, human-readable PDF from live records."""
    pdf = await build_instant_pdf(orchestrator._client)
    return Response(content=pdf, media_type="application/pdf", headers={
        "Content-Disposition": "attachment; filename=Pipeline_Autopilot_Instant_Report.pdf",
        "Cache-Control": "no-store",
    })


@public.post("/reports/weekly/send")
async def send_weekly_report(x_report_token: str = Header("")):
    """Invoked by a scheduled GitHub Action; never needs a human response."""
    secret = os.getenv("WEEKLY_REPORT_TOKEN", "")
    if not secret or not secrets.compare_digest(x_report_token, secret):
        raise HTTPException(status_code=403, detail="Forbidden")
    pool = await db.get_pool()
    now = datetime.now(timezone.utc)
    week_start = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    end = week_start
    start = end - timedelta(days=7)
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(2316001)")
            enabled = await conn.fetchval("SELECT enabled FROM public.notification_settings WHERE id=1")
            if not enabled:
                return {"status": "disabled"}
            exists = await conn.fetchval("SELECT 1 FROM public.weekly_report_deliveries WHERE week_start=$1", start)
            if exists:
                return {"status": "already_sent", "week_start": start.isoformat()}
            stats = await conn.fetch("""SELECT error_type,status,origin,count(*) AS total
                FROM public.audit_log WHERE created_at >= $1 AND created_at < $2
                GROUP BY error_type,status,origin ORDER BY total DESC""", start, end)
            payload = [dict(r) for r in stats]
            # Send while holding a lock to avoid concurrent duplicates. A provider
            # timeout after accepting a message can still cause a retry duplicate.
            # The LLM summarizes aggregate counts only; database numbers remain authoritative.
            summary = ""
            if orchestrator._client is not None:
                result = await agents._chat(
                    orchestrator._client,
                    "Summarize ETL recovery counts in two short factual sentences. "
                    "Do not invent incidents, claim missing records were restored, "
                    "or ask for human action. Return JSON with a summary field.",
                    json.dumps(payload),
                    model=os.getenv("REMEDIATION_GROQ_MODEL", "openai/gpt-oss-120b"),
                )
                if isinstance(result, dict):
                    summary = str(result.get("summary", ""))[:700]
            mailer.send_weekly_report(start, end, payload, summary)
            await conn.execute("""INSERT INTO public.weekly_report_deliveries(week_start,sent_at)
                VALUES($1,NOW())""", start)
    return {"status": "sent", "week_start": start.isoformat()}


@app.websocket("/api/ws/pipelines")
async def ws_pipelines(ws: WebSocket):
    if not auth.ws_user(ws):
        await ws.accept()
        await ws.close(code=4401)
        return
    await manager.connect(ws)

    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        await manager.disconnect(ws)
    except Exception:
        await manager.disconnect(ws)


demo_sessions.bind(list_pipelines, get_audit, get_lineage, get_data_flow_preview, get_etl_activity, instant_report, get_alert_status)

app.include_router(public)
app.include_router(api)
app.mount("/api/demo", demo_sessions.app)

app.add_middleware(
    CORSMiddleware,
    allow_credentials=False,
    allow_origins=[x.strip() for x in os.getenv("ALLOWED_ORIGINS", "https://pipeline-autopilot.netlify.app,http://localhost:3000").split(",") if x.strip()],
    allow_methods=["*"],
    allow_headers=["*"],
)
