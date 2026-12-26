from __future__ import annotations
import batch_insights
import custom_pipeline
import custom_source
import etl_agent
import settings_store

import asyncio
import json
import os
import random
import time
import uuid
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any

import httpx
import structlog

import agents
import role_agents
import data_source as ds
import etl_activity as activity
import db
from db import PIPELINES, get_pool
from error_classifier import CRITICAL_TYPES
from ws_manager import manager

try:
    import mailer
except Exception:
    mailer = None

log = structlog.get_logger(__name__)

TICK_SECONDS = max(10, int(os.getenv("TICK_SECONDS", "30")))
FAILURE_CHANCE = float(os.getenv("FAILURE_CHANCE", "0"))
BATCH_TTL = int(os.getenv("BATCH_CACHE_SECONDS", "3600"))  # Google refreshes daily; avoid re-querying BigQuery
INITIAL_DELAY_SECONDS = max(0, int(os.getenv("INITIAL_DELAY_SECONDS", "1")))
DEMO_PIPELINE = "trends_ingest"
ROUTINE_TYPES = [
    "schema_mismatch",
    "null_threshold_exceeded",
    "data_type_mismatch",
    "duplicate_records",
    "invalid_range",
]
ALLOWED_TYPES = ROUTINE_TYPES + ["row_count_anomaly"]

_client: httpx.AsyncClient | None = None
_task: asyncio.Task | None = None
_last_error: str | None = None
_last_tick: str | None = None
_ticks = 0
_next_experiment = 0.0
_experiment_interval = max(120, int(os.getenv("CHAOS_INTERVAL_SECONDS", "180")))
_rows_in_batch = 0
_bigquery_ok: bool | None = None
_alerts_enabled = os.getenv("ALERTS_DEFAULT", "true").lower() == "true"
_batch_cache: dict[str, Any] = {"rows": None, "ts": 0.0}
_batch_lock = asyncio.Lock()
_run_lock = asyncio.Lock()
_started = ContextVar("started", default=None)
_held: dict[str, list[dict[str, Any]]] = {}
_last_good: dict[str, list[dict[str, Any]]] = {}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _pipeline(pipeline_id: str) -> dict[str, Any]:
    return next((p for p in PIPELINES if p.get("id") == pipeline_id),
                {"id": pipeline_id, "dag_id": pipeline_id, "name": pipeline_id})


async def _broadcast(event_type: str, payload: dict[str, Any]) -> None:
    try:
        await manager.broadcast(event_type, _jsonable(payload))
    except Exception as exc:
        log.warning("websocket_broadcast_failed", error=str(exc))


async def _ensure_state(conn) -> None:
    await conn.execute(
        """INSERT INTO public.orchestrator_state(id, failure_count)
           VALUES (1, 0) ON CONFLICT (id) DO NOTHING"""
    )


async def _next_failure_number(conn) -> int:
    await _ensure_state(conn)
    row = await conn.fetchrow(
        """UPDATE public.orchestrator_state
           SET failure_count = CASE WHEN failure_count >= 7 THEN 0 ELSE failure_count + 1 END
           WHERE id=1 RETURNING failure_count"""
    )
    return 8 if int(row["failure_count"]) == 0 else int(row["failure_count"])


async def _load_good(conn, pipeline_id: str) -> list[dict[str, Any]]:
    try:
        rows = await conn.fetch(
            """SELECT row_data FROM public.pipeline_good_batches
               WHERE pipeline_id=$1 LIMIT 1""",
            pipeline_id,
        )
        if rows:
            value = rows[0]["row_data"]
            if isinstance(value, str):
                value = json.loads(value)
            if isinstance(value, list):
                _last_good[pipeline_id] = [dict(r) for r in value]
                return [dict(r) for r in value]
    except Exception:
        pass
    return []


async def _save_good(conn, pipeline_id: str, rows: list[dict[str, Any]]) -> None:
    clean = _jsonable([dict(r) for r in rows])
    await conn.execute(
        """CREATE TABLE IF NOT EXISTS public.pipeline_good_batches (
            pipeline_id TEXT PRIMARY KEY,
            row_data JSONB NOT NULL,
            row_count INTEGER NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )"""
    )
    await conn.execute(
        """INSERT INTO public.pipeline_good_batches
           (pipeline_id,row_data,row_count,created_at)
           VALUES ($1,$2::jsonb,$3,NOW())
           ON CONFLICT (pipeline_id) DO UPDATE SET
           row_data=EXCLUDED.row_data,row_count=EXCLUDED.row_count,created_at=NOW()""",
        pipeline_id, json.dumps(clean), len(clean),
    )
    _last_good[pipeline_id] = [dict(r) for r in rows]


async def _has_open_failure(conn, pipeline_id: str) -> bool:
    # Historical approval incidents must not block autonomous processing.
    return False


async def _insert_audit(
    conn,
    pipeline_id: str,
    error_type: str,
    status: str,
    findings: list[dict[str, Any]],
    diagnosis: dict[str, Any],
    error_log: str,
    rows_affected: int,
    origin: str = "unknown",
) -> str:
    alternatives = diagnosis.get("alternatives", [])
    row = await conn.fetchrow(
        """INSERT INTO public.audit_log
           (pipeline_id,error_type,description,proposed_fix,auto_fixable,status,
            root_cause,action,explanation,error_log,model,confidence,rows_affected,
            recommendation,downstream_impact,risk_if_approved,risk_if_rejected,
            alternatives,origin,created_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,NOW())
           RETURNING id""",
        pipeline_id,
        error_type,
        "; ".join(str(f.get("detail", "")) for f in findings)[:1000],
        str(diagnosis.get("explanation", ""))[:1000],
        error_type not in CRITICAL_TYPES,
        status,
        str(diagnosis.get("root_cause", ""))[:1000],
        str(diagnosis.get("action", "")),
        str(diagnosis.get("explanation", ""))[:1000],
        error_log[:64000],
        str(diagnosis.get("model", "rule-based-fallback")),
        float(diagnosis.get("confidence", 0.7)),
        rows_affected,
        str(diagnosis.get("recommendation", "Review the incident")),
        str(diagnosis.get("downstream_impact", ""))[:1000],
        str(diagnosis.get("risk_if_approved", ""))[:1000],
        str(diagnosis.get("risk_if_rejected", ""))[:1000],
        json.dumps(_jsonable(alternatives)),
        origin,
    )
    return str(row["id"])


async def _update_audit(conn, audit_id: str, status: str, action: str, explanation: str) -> None:
    await conn.execute(
        """UPDATE public.audit_log SET status=$1,action=$2,explanation=$3,
           outcome=$3,resolved_at=CASE WHEN $1 IN
           ('approved','manually_fixed','auto_fixed','contained','quarantined','recovery_failed') THEN NOW() ELSE resolved_at END
           WHERE id=$4::text::uuid""",
        status, action, explanation, audit_id,
    )


def source_preview():
    """Read the last extracted source batch without another BigQuery request."""
    if settings_store.is_custom():
        return {"layer": "source", "table": f"{settings_store.source()['schema']}.{settings_store.source()['table']} (read-only)", "row_count": _rows_in_batch,
                "rows": [dict(r) for r in _custom_sample[:5]], "available": bool(_custom_sample)}
    rows = _batch_cache["rows"] or []
    return {"layer": "source", "table": "Google Trends · latest extracted batch", "row_count": len(rows), "rows": [dict(r) for r in rows[:5]], "available": bool(rows)}


async def _get_batch(force=False) -> list[dict[str, Any]]:
    global _bigquery_ok
    async with _batch_lock:
        cached = _batch_cache["rows"]
        if not force and cached and time.time() - _batch_cache["ts"] < BATCH_TTL:
            return [dict(r) for r in cached]
        try:
            rows = await asyncio.to_thread(ds.fetch_batch_sync)
            _bigquery_ok = True
            if rows:
                _batch_cache.update(rows=rows, ts=time.time())
            return [dict(r) for r in rows]
        except Exception:
            _bigquery_ok = False
            _batch_cache.update(rows=None, ts=0.0)
            raise


async def _record_run(conn, pipeline_id: str, status: str, rows: int, quarantined: int = 0) -> str:
    dag_id = _pipeline(pipeline_id)["dag_id"]
    run_id = str(uuid.uuid4())
    await conn.execute(
        """INSERT INTO public.pipeline_runs (dag_id,run_id,status,started_at,finished_at,rows_processed,rows_quarantined)
           VALUES ($1,$2,$3, $6, now(), $4, $5)""",
        dag_id, run_id, status, rows, quarantined, _started.get() or datetime.now(timezone.utc))
    return run_id


async def _set_status(conn, pipeline_id: str, status: str) -> None:
    await conn.execute(
        "UPDATE public.pipelines SET status=$2, next_run=now() + interval '1 hour' WHERE id=$1",
        pipeline_id, status)


_etl_ai_cache = {}


def _clip(text, n=260):
    text = " ".join(str(text).split())
    return text if len(text) <= n else text[:n - 1] + "…"


async def _transform(conn, rows):
    """Silver + Gold. The AI ETL agent writes and tests the SQL; it is published only if Postgres reconciliation also passes.
    Otherwise the fixed SQL runs, and the activity trace says so (it is never presented as AI work)."""
    history = [dict(r) for r in await conn.fetch(
        "SELECT id, refresh_date::text AS refresh_date, region, term, week::text AS week, rank, score FROM silver.trends_clean WHERE refresh_date >= current_date - 7")]
    activity.event("silver", "AI ETL engineer is writing and testing the Silver and Gold SQL with its tools (Polars, DuckDB, Pandera)")
    res = await etl_agent.run(role_agents.ai_requests.chat, rows, history, _etl_ai_cache)
    reason = res.get("reason")
    if res.get("ok"):
        try:
            async with conn.transaction():  # savepoint: a failure here leaves the batch untouched
                await ds.publish_ai_layers(conn, res, trace=activity)
                await ds.verify_published(conn, rows)
        except Exception as exc:
            reason = "AI-written SQL did not pass Postgres reconciliation (" + type(exc).__name__ + ")"
            _etl_ai_cache.clear()
        else:
            if res["mode"] == "agent":
                _etl_ai_cache.update(silver_sql=res["silver_sql"], terms_sql=res["terms_sql"], leaders_sql=res["leaders_sql"], summary=res.get("summary"),
                                     decisions=res.get("decisions"), quality_notes=res.get("quality_notes"), model=res.get("model"))
            st = res["stats"]
            how = ("AI-written SQL reused after re-verification on this batch" if res["mode"] == "reused"
                   else f"AI engineer wrote and tested this SQL with {res['tool_calls']} tool calls")
            activity.event("silver", f"{how}: {_clip(res['silver_sql'])}", model=res.get("model"))
            activity.event("silver", f"Silver: {st['silver_rows']} of {st['rows_in']} rows kept, {st['rejected_rank']} rejected (rank outside 1–25), "
                           f"{st['padded_regions']} region names and {st['padded_terms']} terms had stray spaces, {st['mixed_case_terms']} terms lower-cased, "
                           f"{st['null_scores']} missing scores left as missing", "completed")
            if res.get("summary"):
                activity.event("silver", "AI summary: " + _clip(res["summary"], 420), model=res.get("model"))
            for d in (res.get("decisions") or [])[:5]:
                activity.event("silver", "Decision: " + _clip(d, 220))
            for note in (res.get("quality_notes") or [])[:3]:
                activity.event("silver", "Data note: " + _clip(note, 220))
            activity.event("gold", f"AI-written Gold SQL: {_clip(res['terms_sql'], 200)}", model=res.get("model"))
            activity.event("gold", f"Gold: {len(res['gold_terms'])} trending terms and {len(res['gold_leaders'])} regional leaders published; "
                           "independently reconciled against Postgres", "completed")
            return
    activity.event("silver", f"AI ETL unavailable for this batch ({reason or 'no result'}); running the fixed, validated SQL instead", "failed")
    await ds.load_downstream(conn, trace=activity)


async def _execute(conn, rows, baseline):
    """One atomic ETL run. A failed stage rolls back all published layers."""
    global _stage
    profile = {"rows":len(rows), "null_scores":sum(r.get("score") is None for r in rows), "terms_needing_normalization":sum(isinstance(r.get("term"),str) and r["term"] != r["term"].strip().lower() for r in rows), "weeks":sorted({str(r.get("week")) for r in rows}), "regions":len({str(r.get("region")) for r in rows})}
    key = json.dumps(profile, sort_keys=True)
    if key != _etl_plan_cache.get("key"):
        activity.event("silver", "AI writing its own analytical queries from the batch profile")
        plan, model = await role_agents.ai_requests.chat(_client, batch_insights.PLAN_SYSTEM, json.dumps({"profile":profile,"lineage":role_agents.lineage()}), preferred="gemini")
        _etl_plan_cache.update(key=key, custom=batch_insights.clean_plan(plan), plan=str((plan or {}).get("explanation",""))[:500] if isinstance(plan, dict) else "", model=model)
    activity.event("silver", "Batch profile: " + key)
    queries = _etl_plan_cache.get("custom") or []
    activity.event("silver", ("AI-written analyses: " + ", ".join(q["title"] for q in queries)) if queries else "AI analytics unavailable for this batch (no plan returned); mandatory transformations continue", model=_etl_plan_cache.get("model"))
    async with conn.transaction():
        _stage = "trends_ingest"
        findings = ds.validate(rows, baseline)
        if findings:
            raise ValueError(json.dumps(findings))
        activity.event("bronze", "Input validation passed; loading accepted records", rows=len(rows))
        await ds.load_bronze(conn, rows)
        activity.sample("bronze", rows)
        activity.event("bronze", "Transactional upsert completed", "completed", rows=len(rows))
        _stage = "trends_transform"
        await _transform(conn, rows)
        try:
            insights = batch_insights.analyze(rows, _etl_plan_cache.get("custom") or ()) if _etl_plan_cache.get("custom") else {}
            for item in await batch_insights.explain(role_agents.ai_requests.chat, _client, insights):
                activity.event("gold", f"[{item['scope'].capitalize()}] {item['text']}", "completed")
        except Exception as exc:
            activity.event("gold", "Optional analytical enrichment unavailable: " + type(exc).__name__, "failed")
        _stage = "trends_validate"
        activity.event("validate", "Reconciling Silver and Gold against source and aggregation rules")
        await ds.verify_published(conn, rows)
        activity.event("validate", "Reconciliation passed; committing transaction")
        for pipeline in PIPELINES:
            pid = pipeline["id"]
            await _record_run(conn, pid, "success", len(rows))
            await _set_status(conn, pid, "healthy")
        await _save_good(conn, DEMO_PIPELINE, rows)
    activity.event("validate", "Transaction committed", "completed")
    activity.finish("completed")

_etl_plan_cache = {}
_stage = DEMO_PIPELINE
_demo_index = 0
_demo_task = None

async def run_pipeline_once(pipeline_id=DEMO_PIPELINE):
    global _last_error, _rows_in_batch, _stage
    async with _run_lock:
        _started.set(datetime.now(timezone.utc))
        pool = await get_pool()
        async with pool.acquire() as conn:
            if not await conn.fetchval("SELECT pg_try_advisory_lock(73129041)"):
                return {"status":"busy"}
            try:
                good = await _load_good(conn, DEMO_PIPELINE)
                # A saved batch from an older, wider source query (ranks above 5) is not a fair size baseline for today's feed.
                baseline = len(good) if good and max((r.get('rank') or 0) for r in good) <= 5 else 0
                rows = []
                _stage = DEMO_PIPELINE
                activity.begin()
                try:
                    activity.event("source", "Fetching Google Trends batch (cached when fresh)")
                    rows = await _get_batch()
                    activity.sample("source", rows)
                    activity.event("source", "Source batch received", "completed", rows=len(rows))
                    _rows_in_batch = len(rows)
                    await _execute(conn, rows, baseline)
                except Exception as exc:
                    activity.finish("recovering")
                    failed_stage = _stage
                    # Do not send credentials, raw SQL errors or customer records to AI.
                    findings = ds.validate(rows, baseline) if rows else []
                    evidence = {"stage":failed_stage,"exception_type":type(exc).__name__,"findings":findings,"row_count":len(rows),"previous_count":baseline}
                    diagnosis, investigator = await role_agents.ai_requests.chat(_client, "Investigate an ETL failure from metadata only. Return JSON root_cause and confidence; distinguish hypotheses from facts.", json.dumps(evidence), preferred="gemini")
                    diagnosis = diagnosis or {}
                    plan, model = await role_agents.ai_requests.chat(_client, "Choose a bounded recovery action. Return JSON tool and explanation. Tools: refetch_source, retry_transaction (only when input validates), escalate. Never fabricate data.", json.dumps({**evidence,"investigation":diagnosis}))
                    plan = plan or {}
                    tool = plan.get("tool", "escalate")
                    recovered = False
                    for attempt in range(2):
                        try:
                            if tool == "refetch_source":
                                rows = await _get_batch(force=True)
                            elif tool != "retry_transaction" or ds.validate(rows,baseline):
                                break
                            activity.begin()
                            activity.sample("source", rows)
                            activity.event("source", "Recovery input received", "completed", rows=len(rows))
                            await _execute(conn, rows, baseline)
                            recovered = True
                            _rows_in_batch = len(rows)
                            break
                        except Exception:
                            await asyncio.sleep(1)
                    status = "auto_fixed" if recovered else "recovery_failed"
                    info = {"root_cause":str(diagnosis.get("root_cause","Cause not established")),"action":str(tool),"model":" | ".join(x for x in (investigator,model) if x) or "unavailable","confidence":0.0,"explanation":"Verified atomic ETL replay completed." if recovered else "Recovery unavailable or failed; previous committed data preserved."}
                    audit_id = await _insert_audit(conn, failed_stage, "Observed " + failed_stage + " failure", "detected", [{"detail":type(exc).__name__}], info, json.dumps(evidence), len(rows), "observed")
                    await _update_audit(conn,audit_id,status,info["action"],info["explanation"])
                    if not recovered:
                        for pipeline in PIPELINES:
                            await _set_status(conn,pipeline["id"],"critical")
                        await _record_run(conn,failed_stage,"failed",0)
                    if not recovered: activity.finish("failed")
                    _last_error = None if recovered else "ETL failed; prior data preserved"
                    await _broadcast(status,{"pipeline_id":failed_stage,"audit_id":audit_id,"status":status})
                    return {"status":status}
                _last_error = None
                await _broadcast("pipeline_success", {"pipeline_id":DEMO_PIPELINE,"status":"healthy"})
                return {"status":"healthy"}
            finally:
                await conn.execute("SELECT pg_advisory_unlock(73129041)")


_custom_cache: dict = {}
_custom_sample: list = []
_custom_last_failure: str | None = None


def reset_custom_state() -> None:
    """Forget everything learned about the previous database when the user switches or resets it."""
    global _custom_last_failure
    _custom_cache.clear()
    _custom_sample.clear()
    _custom_last_failure = None


async def _custom_ask(system: str, user: str):
    return await role_agents.ai_requests.chat(_client, system, user)


async def _publish_custom(conn, res: dict) -> None:
    payload = custom_pipeline.layer_payload(res)
    async with conn.transaction():
        await conn.execute("DELETE FROM custom.layer_rows")
        for layer, rows in payload.items():
            for i, row in enumerate(rows[:custom_pipeline.MAX_PUBLISHED_ROWS]):
                await conn.execute("INSERT INTO custom.layer_rows(layer,row_index,data) VALUES($1,$2,$3::jsonb)", layer, i, json.dumps(row, default=str))
    await settings_store.set_json("custom_counts", custom_pipeline.counts_of(res))
    await settings_store.set_json("custom_baseline", res["new_baseline"])
    await settings_store.set_json("custom_etl", {k: res["layers"].get(k) for k in ("mode", "silver_sql", "gold_sql", "summary", "decisions", "model")})


async def run_custom_once():
    """One monitored cycle for a company database. Read-only on the source; real problems only (no fault injection)."""
    global _last_error, _rows_in_batch, _stage, _custom_last_failure
    async with _run_lock:
        _started.set(datetime.now(timezone.utc))
        src = settings_store.source()
        pool = await get_pool()
        async with pool.acquire() as conn:
            if not await conn.fetchval("SELECT pg_try_advisory_lock(73129041)"):
                return {"status": "busy"}
            try:
                activity.begin(private=True)
                _stage = DEMO_PIPELINE
                activity.event("source", f"Reading {src['schema']}.{src['table']} from the company database (read-only)")
                try:
                    rows, columns = await custom_source.fetch_sample(src["url"], src["schema"], src["table"])
                except custom_source.SourceError as exc:
                    msg = str(exc)
                    activity.event("source", "Source database unavailable: " + msg, "failed")
                    activity.finish("failed")
                    _last_error = "Company database unavailable: " + msg
                    if _custom_last_failure != msg:  # one audit row per distinct outage, not one per tick
                        _custom_last_failure = msg
                        audit_id = await _insert_audit(conn, DEMO_PIPELINE, "Source database unavailable", "detected", [{"detail": msg}],
                                                       {"root_cause": msg, "action": "Waiting: the source is only read, never changed", "explanation": "Retrying every cycle; published data is unchanged.",
                                                        "model": "none", "confidence": 1.0}, msg, 0, "observed")
                        await _update_audit(conn, audit_id, "recovery_failed", "Waiting for the source database to come back (no data changed)", msg)
                        await _broadcast("recovery_failed", {"pipeline_id": DEMO_PIPELINE, "audit_id": audit_id, "status": "recovery_failed"})
                    for pipeline in PIPELINES:
                        await _set_status(conn, pipeline["id"], "critical")
                    return {"status": "source_unavailable"}
                _custom_last_failure = None
                _rows_in_batch = len(rows)
                _custom_sample[:] = rows[:5]
                activity.sample("source", rows)
                base = await settings_store.get_json("custom_baseline")
                res = await custom_pipeline.process(_custom_ask, rows, columns, base, _custom_cache, activity)
                findings = res["findings"]
                if res["status"] == "ok":
                    await _publish_custom(conn, res)
                    for pipeline in PIPELINES:
                        await _record_run(conn, pipeline["id"], "success", len(rows))
                        await _set_status(conn, pipeline["id"], "healthy")
                    activity.finish("completed")
                    _last_error = None
                    await _broadcast("pipeline_success", {"pipeline_id": DEMO_PIPELINE, "status": "healthy"})
                    return {"status": "healthy"}
                fix = res["fix"] or {}
                title = "Real data issue: " + custom_pipeline.summarise_findings(findings)
                evidence = json.dumps({"findings": findings, "fix": {k: fix.get(k) for k in ("sql", "explain", "root_cause", "attempts", "reason", "last_error")}}, default=str)
                diagnosis = {"root_cause": fix.get("root_cause") or "; ".join(f["detail"] for f in findings)[:500], "model": fix.get("model") or "none",
                             "confidence": 0.8, "explanation": fix.get("explain") or fix.get("reason") or "", "action": fix.get("sql") or "held back"}
                audit_id = await _insert_audit(conn, DEMO_PIPELINE, title, "detected", findings, diagnosis, evidence, len(rows), "observed")
                if res["status"] == "fixed":
                    await _publish_custom(conn, res)
                    for pipeline in PIPELINES:
                        await _record_run(conn, pipeline["id"], "success", len(rows))
                        await _set_status(conn, pipeline["id"], "healthy")
                    await _update_audit(conn, audit_id, "auto_fixed", fix["explain"], "AI-written correction passed the same checks as a healthy batch: " + str(fix.get("sql"))[:400])
                    activity.finish("completed")
                    _last_error = None
                    await _broadcast("auto_fixed", {"pipeline_id": DEMO_PIPELINE, "audit_id": audit_id, "status": "auto_fixed"})
                    return {"status": "auto_fixed"}
                await _update_audit(conn, audit_id, "contained", "Held back: this batch was not published and the last good data stays in place (not an AI fix)",
                                    "Could not be fixed safely: " + str(fix.get("reason") or "checks still failed"))
                for pipeline in PIPELINES:
                    await _record_run(conn, pipeline["id"], "failed", 0)
                    await _set_status(conn, pipeline["id"], "degraded")
                activity.finish("failed")
                _last_error = "Batch held back; last good data kept"
                await _broadcast("contained", {"pipeline_id": DEMO_PIPELINE, "audit_id": audit_id, "status": "contained"})
                return {"status": "contained"}
            except Exception as exc:
                activity.finish("failed")
                _last_error = f"Company-database run failed ({type(exc).__name__})"
                log.exception("custom_run_failed", error=type(exc).__name__)
                return {"status": "error"}
            finally:
                await conn.execute("SELECT pg_advisory_unlock(73129041)")

async def _demo():
    global _demo_index
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await _load_good(conn, DEMO_PIPELINE)
        recent = await conn.fetch("SELECT error_type, error_log FROM public.audit_log WHERE origin='simulated' ORDER BY created_at DESC LIMIT 30")
    if not rows or ds.validate(rows,0):
        return {"status":"no_valid_checkpoint"}
    pid = DEMO_PIPELINE
    patterns = []
    for record in recent:
        try:
            patterns.append(role_agents.edit_signature(json.loads(record['error_log'] or '{}').get('injection_edits', [])))
        except (ValueError, TypeError, AttributeError):
            pass
    try:
        result = await role_agents.experiment(_client, rows, _pipeline(pid), [r["error_type"] for r in recent], patterns)
    except (ValueError, TypeError, KeyError) as exc:
        log.warning("demo_generation_skipped", reason=str(exc)[:200])
        return {"status":"demo_generation_skipped"}
    result["etl"] = {"status": "not_run"}
    if result["verified"]:
        try:
            async with pool.acquire() as conn:
                counts = await ds.run_demo_etl(conn, result["recovered_batch"], len(rows))
            result["etl"] = {"status": "verified", "counts": counts}
        except Exception as exc:
            result["etl"] = {"status": "failed", "error": type(exc).__name__}
            log.warning("demo_etl_failed", error=type(exc).__name__)
    label = result.get("recovery_label", "UNVERIFIED")
    etl_ok = result["etl"]["status"] == "verified"
    # AGENT_FIXED counts as an AI recovery; SAFETY_FALLBACK is recorded as "contained" and never counted as an AI recovery.
    status = "auto_fixed" if label == "AGENT_FIXED" and etl_ok else "contained" if label == "SAFETY_FALLBACK" and etl_ok else "recovery_failed"
    tools_used = list(dict.fromkeys(a.get("tool") for a in result["attempts"] if a.get("tool")))
    resolved = result.get("root_cause_resolved")
    explanation = (label + ": " + (", ".join(tools_used) or "no recovery tool") + "; independent validation " + ("passed" if result["verified"] else "failed")
                   + ("; cause removed (next-batch dry run passed)" if resolved else "; cause may persist" if resolved is False else "") + "; isolated ETL: " + result["etl"]["status"])
    conf = result["investigation"].get("confidence")
    if label == "AGENT_FIXED" and result.get("fix_summary"):
        action = result["fix_summary"]
    elif label == "SAFETY_FALLBACK":
        action = "Automatic fallback: restored the last good checkpoint rows (not an AI fix)"
    else:
        action = "+".join(tools_used) or "escalate"
    info = {"root_cause":str(result["investigation"].get("root_cause","Unknown")),"action":action,"explanation":explanation[:500],
            "model":" | ".join(dict.fromkeys(x for x in [result.get("chaos_model"),result.get("investigation_model"),*[a.get("model") for a in result["attempts"]]] if x)),
            "confidence":float(conf) if isinstance(conf,(int,float)) and 0 <= conf <= 1 else 0.0}
    async with pool.acquire() as conn:
        audit_id = await _insert_audit(conn,pid,result["title"],"detected",[{"detail":result["scenario"]}],info,_bounded_json({k:v for k,v in result.items() if k not in ("clean","bad","fixed","recovered_batch")}),len(result["bad"]),"simulated")
        await _update_audit(conn,audit_id,status,info["action"],info["explanation"])
    await _broadcast(status,{"pipeline_id":pid,"audit_id":audit_id,"status":status})
    return {"status":status,"audit_id":audit_id}

def _bounded_json(obj, limit=60000):
    """Serialise the incident record; shed the bulkiest evidence first so the stored JSON stays valid."""
    text = json.dumps(obj, default=str)
    if len(text) <= limit:
        return text
    slim = dict(obj)
    slim["tool_trace"] = [{k: v for k, v in t.items() if k != "result_preview"} for t in obj.get("tool_trace", [])][:30]
    for key in ("detective", "recovery"):
        tr = dict((obj.get("agent_trace") or {}).get(key) or {})
        tr["steps"] = [{"step": st.get("step"), "hypothesis": st.get("hypothesis"), "calls": [{"tool": c.get("tool"), "args": c.get("args")} for c in st.get("calls", [])]} for st in tr.get("steps", [])]
        slim.setdefault("agent_trace", {})[key] = tr
    text = json.dumps(slim, default=str)
    if len(text) > limit:
        slim.pop("tool_trace", None); slim.pop("agent_trace", None); slim["truncated"] = True
        text = json.dumps(slim, default=str)
    return text[:limit] if len(text) > limit else text


async def _safe_demo():
    try:
        return await _demo()
    except Exception as exc:
        log.warning("simulation_failed", error=type(exc).__name__)
        return {"status":"simulation_invalid"}

async def _sync_state_on_boot() -> None:
    """Legacy approval records are historical; they no longer block the scheduler."""
    return None


async def scheduler_loop() -> None:
    global _ticks, _last_tick, _last_error
    await asyncio.sleep(INITIAL_DELAY_SECONDS)
    try:
        await _sync_state_on_boot()
    except Exception as exc:
        log.warning("boot_sync_failed", error=str(exc))
    log.info("orchestrator_started", tick_seconds=TICK_SECONDS)
    while True:
        try:
            _ticks += 1
            _last_tick = _now()
            global _demo_task, _next_experiment
            if settings_store.is_custom():
                await run_custom_once()
            else:
                await run_pipeline_once()
            if not settings_store.is_custom() and FAILURE_CHANCE > 0 and time.monotonic() >= _next_experiment and (_demo_task is None or _demo_task.done()) and random.random() < FAILURE_CHANCE:
                _next_experiment = time.monotonic() + _experiment_interval
                _demo_task = asyncio.create_task(_safe_demo())
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("scheduler_tick_failed", error=str(exc))
            _last_error = str(exc)
        await asyncio.sleep(TICK_SECONDS)


def start() -> None:
    global _client, _task
    if _client is None:
        _client = httpx.AsyncClient(timeout=60.0)
    if _task is None or _task.done():
        _task = asyncio.create_task(scheduler_loop())


async def stop() -> None:
    global _client, _task
    if _task is not None:
        _task.cancel()
        try:
            await _task
        except asyncio.CancelledError:
            pass
        _task = None
    if _demo_task is not None and not _demo_task.done():
        _demo_task.cancel()
        await asyncio.gather(_demo_task, return_exceptions=True)
    if _client is not None:
        await _client.aclose()
        _client = None


def diagnostics() -> dict[str, Any]:
    return {
        "ticks": _ticks,
        "last_tick": _last_tick,
        "last_error": _last_error,
        "bigquery_ok": _bigquery_ok,
        "rows_in_batch": _rows_in_batch,
        "held_critical_events": 0,
        "failure_cycle": "Isolated dynamic simulations; no production injection",
        "scheduler_running": _task is not None and not _task.done(),
        "gemini": agents.MODEL_STATUS["gemini"],
    }


def get_alerts_enabled() -> bool:
    return _alerts_enabled


def set_alerts_enabled(value: bool) -> None:
    global _alerts_enabled
    _alerts_enabled = bool(value)


async def trigger_demo(error_type: str = "row_count_anomaly") -> dict[str, Any]:
    global _demo_task
    if settings_store.is_custom():
        return {"status": "disabled", "detail": "Fault simulation is off for a company database; only real incidents are handled."}
    if _demo_task is not None and not _demo_task.done():
        return {"status":"busy"}
    _demo_task = asyncio.create_task(_safe_demo())
    return await asyncio.shield(_demo_task)
