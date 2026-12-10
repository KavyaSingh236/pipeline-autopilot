"""Controlled tool environment shared by the Detective and Recovery agents.

Every call is argument-validated (Pydantic), role-checked, size-capped, cached when
read-only, and recorded in an execution trace that feeds the audit log. Tool
descriptions say what a tool *does*; they never say which incident it fixes.
"""
from __future__ import annotations

import json
import re
import threading
import time
from collections import Counter
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

import dbt_runner
import validator
from pipeline_env import FIELDS, PipelineEnv
from engineering_tools import bulk_insert

Layer = Literal["raw", "bronze", "silver", "gold_terms", "gold_leaders"]
Stage = Literal["extract", "bronze", "silver", "gold"]
MAX_RESULT_CHARS = 3500


class _Args(BaseModel):
    model_config = ConfigDict(extra="forbid")


class NoArgs(_Args):
    pass


class GetStageLogs(_Args):
    stage: Stage
    n: int = Field(20, ge=1, le=60)


class GetSchema(_Args):
    layer: Layer


class RunSql(_Args):
    query: str = Field(min_length=6, max_length=2000)

    @model_validator(mode="before")
    @classmethod
    def _alias(cls, v):  # models often name this argument sql / sql_query instead of query
        if isinstance(v, dict) and "query" not in v:
            for k in ("sql", "sql_query", "q"):
                if isinstance(v.get(k), str):
                    v = {"query": v[k]}
                    break
        return v


class ProfileBatch(_Args):
    layer: Layer
    columns: list[str] | None = Field(None, max_length=10)


class CompareToSource(_Args):
    layer: Literal["bronze", "silver", "gold_terms", "gold_leaders"]


class RerunStage(_Args):
    stage: Stage


class PatchStage(_Args):
    stage: Stage
    table: str | None = None   # only meaningful for the gold stage
    sql: str = Field(min_length=10, max_length=1500)
    explain: str | None = Field(None, max_length=240)   # one plain-English sentence on what this correction does to the data (shown in the audit log)

    @model_validator(mode="after")
    def _table_only_for_gold(self):
        if self.stage != "gold":
            self.table = None
        elif self.table not in (None, "gold_terms", "gold_leaders"):
            raise ValueError("for the gold stage, table must be gold_terms or gold_leaders")
        return self


class PanderaCheck(_Args):
    layer: Layer


class RepairEdits(_Args):
    layer: Literal["bronze", "silver"]
    edits: list[dict] = Field(min_length=1, max_length=24)


class SubmitDiagnosis(_Args):
    root_cause: str = Field(min_length=8, max_length=800)
    affected_stage: Stage
    evidence: list[str] = Field(default_factory=list, max_length=8)
    confidence: float = Field(0.5, ge=0, le=1)


class SubmitRecovery(_Args):
    summary: str = Field(min_length=3, max_length=800)


# ---------------------------------------------------------------- helpers
def _type_name(v):
    if v is None:
        return "null"
    return {bool: "bool", int: "int", float: "float", str: "str"}.get(type(v), type(v).__name__)


def shrink(obj, depth=0):
    """Bound the size of anything handed back to a model."""
    if isinstance(obj, dict):
        out = {}
        for k, v in list(obj.items())[:40]:
            if k == "lines" and isinstance(v, list):  # log lines are evidence: keep up to 40, each clipped
                out[str(k)] = [x if not isinstance(x, str) or len(x) <= 300 else x[:300] + "..." for x in v[-40:]]
            else:
                out[str(k)] = shrink(v, depth + 1)
        return out
    if isinstance(obj, (list, tuple)):
        items = [shrink(v, depth + 1) for v in obj[:12]]
        return items + [f"... {len(obj) - 12} more"] if len(obj) > 12 else items
    if isinstance(obj, str):
        return obj if len(obj) <= 300 else obj[:300] + "..."
    if isinstance(obj, float) and obj != obj:
        return "nan"
    return obj


_BANNED = re.compile(r"\b(insert|update|delete|drop|create|alter|attach|detach|copy|pragma|install|load|export|import|call|set|reset|checkpoint|vacuum|truncate|"
                     r"read_\w+|glob|httpfs|use|execute|prepare)\b", re.I)


def check_sql(query: str) -> str:
    q = query.strip().rstrip(";").strip()
    if ";" in q:
        raise ValueError("single statement only")
    if "--" in q or "/*" in q:
        raise ValueError("comments are not allowed")
    if not re.match(r"(?is)^(select|with)\b", q):
        raise ValueError("only SELECT / WITH queries are allowed")
    if _BANNED.search(q):
        raise ValueError("query contains a disallowed keyword")
    return q


SCHEMA_SQL = {
    "source_snapshot": "authoritative upstream rows for this batch: id, refresh_date, region, region_id, term, week, rank, score, page",
    "raw_extract": "what the extractor returned, as text; page + the response's own column names",
    "bronze": "loaded rows: row_index, page, id, refresh_date, region, region_id, term, week, rank(INTEGER via try_cast), score(DOUBLE via try_cast), rank_type, score_type",
    "silver": "row_index, id, refresh_date, region, region_id, term, week, rank, score",
    "gold_terms": "term, regions, avg_rank, best_rank",
    "gold_leaders": "region, term, score",
}


def _load_sql_tables(con, env: PipelineEnv):
    L = env.layers
    page_of = {r["id"]: i // env.page_size + 1 for i, r in enumerate(env.source)}
    con.execute("CREATE TABLE source_snapshot(id VARCHAR, refresh_date VARCHAR, region VARCHAR, region_id VARCHAR, term VARCHAR, week VARCHAR, rank INTEGER, score DOUBLE, page INTEGER)")
    bulk_insert(con, "source_snapshot", [tuple(r[k] for k in FIELDS) + (page_of[r["id"]],) for r in env.source])
    cols = sorted({k for r in L["raw"] for k in r if k != "_page"})
    con.execute("CREATE TABLE raw_extract(page INTEGER" + "".join(f', "{c}" VARCHAR' for c in cols) + ")")
    if L["raw"]:
        bulk_insert(con, "raw_extract", [(r["_page"],) + tuple(None if r.get(c) is None else str(r[c]) for c in cols) for r in L["raw"]])
    con.execute("CREATE TABLE bronze_raw(row_index INTEGER, page INTEGER, id VARCHAR, refresh_date VARCHAR, region VARCHAR, region_id VARCHAR, term VARCHAR, week VARCHAR, rank VARCHAR, score VARCHAR, rank_type VARCHAR, score_type VARCHAR)")
    if L["bronze"]:
        bulk_insert(con, "bronze_raw", [
            (i, r["_page"]) + tuple(None if r.get(k) is None else str(r[k]) for k in FIELDS) + (_type_name(r.get("rank")), _type_name(r.get("score"))) for i, r in enumerate(L["bronze"])])
    con.execute("""CREATE VIEW bronze AS SELECT row_index, page, id, refresh_date, region, region_id, term, week, try_cast(rank AS INTEGER) AS rank,
                   try_cast(score AS DOUBLE) AS score, rank_type, score_type FROM bronze_raw""")
    con.execute("CREATE TABLE silver(row_index INTEGER, id VARCHAR, refresh_date VARCHAR, region VARCHAR, region_id VARCHAR, term VARCHAR, week VARCHAR, rank INTEGER, score DOUBLE)")
    if L["silver"]:
        bulk_insert(con, "silver", [(i,) + tuple(r[k] for k in FIELDS) for i, r in enumerate(L["silver"])])
    con.execute("CREATE TABLE gold_terms(term VARCHAR, regions BIGINT, avg_rank DOUBLE, best_rank INTEGER)")
    if L["gold_terms"]:
        bulk_insert(con, "gold_terms", [(r["term"], r["regions"], r["avg_rank"], r["best_rank"]) for r in L["gold_terms"]])
    con.execute("CREATE TABLE gold_leaders(region VARCHAR, term VARCHAR, score DOUBLE)")
    if L["gold_leaders"]:
        bulk_insert(con, "gold_leaders", [(r["region"], r["term"], r["score"]) for r in L["gold_leaders"]])


# ---------------------------------------------------------------- tool implementations
def t_get_run_state(env: PipelineEnv, a):
    def warns(stage):
        runs = env._runs[stage]
        return sum(1 for line in env.logs[stage] if line.startswith(f"[run {runs}]") and " WARN" in line)
    L = env.layers
    v = env.last_validation or validator.validate(env)
    return {"batch": {"source_total_rows": len(env.source), "page_size": env.page_size, "pages_expected": env.pages},
            "stages": {"extract": {"rows_out": len(L["raw"]), "pages_returned": len({r["_page"] for r in L["raw"]}), "warnings": warns("extract"), "runs": env._runs["extract"]},
                       "bronze": {"rows_out": len(L["bronze"]), "warnings": warns("bronze"), "runs": env._runs["bronze"]},
                       "silver": {"rows_out": len(L["silver"]), "warnings": warns("silver"), "runs": env._runs["silver"]},
                       "gold": {"gold_terms_rows": len(L["gold_terms"]), "gold_leaders_rows": len(L["gold_leaders"]), "warnings": warns("gold"), "runs": env._runs["gold"]}},
            "latest_validation": validator.summary(v), "dependencies": ["extract", "bronze", "silver", "gold"]}


def t_get_stage_logs(env, a: GetStageLogs):
    """Lines of the most recent run of the stage (older runs are summarised by count)."""
    lines = env.logs[a.stage]
    runs = [int(m.group(1)) for l in lines if (m := re.match(r"\[run (\d+)\]", l))]
    latest = max(runs) if runs else None
    keep = [l for l in lines if latest is not None and l.startswith(f"[run {latest}]")] if latest is not None else lines
    return {"stage": a.stage, "run": latest, "earlier_runs": len(set(runs)) - 1 if runs else 0, "lines": keep[-a.n:]}


EXPECTED_TYPES = {"id": "non-empty str", "refresh_date": "ISO date str", "region": "non-empty str", "region_id": "non-empty str", "term": "non-empty str",
                  "week": "ISO date str", "rank": "int 1..25", "score": "float or null"}


def t_get_schema(env, a: GetSchema):
    rows = env.layers[a.layer]
    cols = sorted({k for r in rows for k in r if k != "_page"})
    observed = {c: dict(Counter(_type_name(r.get(c)) for r in rows)) for c in cols}
    out = {"layer": a.layer, "columns": cols, "observed_types": observed}
    if a.layer in ("raw", "bronze", "silver"):
        out["contract"] = EXPECTED_TYPES
        out["missing_contract_columns"] = sorted(set(FIELDS) - set(cols))
        out["unexpected_columns"] = sorted(set(cols) - set(FIELDS))
    return out


def t_run_sql(env, a: RunSql):
    import duckdb
    q = check_sql(a.query)
    with duckdb.connect(":memory:", config={"enable_external_access": "false", "threads": "1", "memory_limit": "128MB"}) as con:
        _load_sql_tables(con, env)
        cur = con.execute(f"SELECT * FROM ({q}) AS q LIMIT 40")
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    env.tech_used.add("duckdb")
    return {"columns": cols, "rows": rows, "returned": len(rows), "limit": 40}


def t_profile_batch(env, a: ProfileBatch):
    import polars as pl
    rows = env.layers[a.layer]
    if not rows:
        return {"layer": a.layer, "rows": 0}
    cols = a.columns or sorted({k for r in rows for k in r if k != "_page"})
    df = pl.DataFrame({c: [None if r.get(c) is None else str(r[c]) for r in rows] for c in cols})
    prof = {}
    for c in cols:
        vals = [r.get(c) for r in rows]
        nums = [v for v in vals if type(v) in (int, float)]
        s = df[c]
        prof[c] = {"types": dict(Counter(_type_name(v) for v in vals)), "nulls": s.null_count(), "distinct": s.n_unique(),
                   "padded_text": sum(isinstance(v, str) and v != v.strip() for v in vals)}
        if nums:
            prof[c].update(min=min(nums), max=max(nums))
    out = {"layer": a.layer, "rows": len(rows), "columns": prof}
    if "id" in cols:
        out["duplicate_ids"] = len(rows) - df["id"].n_unique()
    if a.layer in ("raw", "bronze"):
        out["rows_per_page"] = dict(sorted(Counter(r["_page"] for r in rows).items()))
    env.tech_used.add("polars")
    return out


def _expected_rows(env, layer):
    if layer == "bronze":
        return [dict(r) for r in env.source], "id"
    exp = validator.expected_layers(env.source)
    if layer == "silver":
        return [dict(zip(FIELDS, r)) for r in exp["silver"]], "id"
    if layer == "gold_terms":
        return [dict(zip(("term", "regions", "avg_rank", "best_rank"), r)) for r in exp["gold_terms"]], "term"
    return [dict(zip(("region", "term", "score"), r)) for r in exp["gold_leaders"]], "region"


def _same(a, b):
    if (isinstance(a, float) or isinstance(b, float)) and type(a) is not bool and type(b) is not bool and isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return abs(float(a) - float(b)) <= 0.011
    return type(a) is type(b) and a == b


def t_compare_to_source(env, a: CompareToSource):
    expected, key = _expected_rows(env, a.layer)
    actual = [{k: v for k, v in r.items() if not k.startswith("_")} for r in env.layers[a.layer]]
    page_of = {r["id"]: i // env.page_size + 1 for i, r in enumerate(env.source)}
    ac = Counter(r.get(key) for r in actual)
    first = {}
    for r in actual:
        first.setdefault(r.get(key), r)
    emap = {r[key]: r for r in expected}
    missing = [k for k in emap if k not in ac]
    unexpected = [k for k in ac if k not in emap]
    dup = [k for k, n in ac.items() if n > 1]
    mism = {}
    for k, er in emap.items():
        ar = first.get(k)
        if ar is None:
            continue
        for c in er:
            if c == key:
                continue
            if not _same(ar.get(c), er[c]):
                m = mism.setdefault(c, {"count": 0, "examples": []})
                m["count"] += 1
                if len(m["examples"]) < 3:
                    m["examples"].append({key: k, "actual": ar.get(c), "source": er[c]})
    out = {"layer": a.layer, "key": key, "rows_actual": len(actual), "rows_expected": len(expected),
           "duplicate_keys": {"count": len(dup), "examples": dup[:5]},
           "missing_keys": {"count": len(missing), "examples": missing[:6]},
           "unexpected_keys": {"count": len(unexpected), "examples": unexpected[:6]},
           "field_mismatches": mism}
    if a.layer in ("bronze", "silver") and missing:
        out["missing_by_source_page"] = dict(sorted(Counter(page_of.get(k) for k in missing).items(), key=lambda kv: (kv[0] is None, kv[0])))
    env.tech_used.add("duckdb")
    return out


def t_run_dbt_test(env, a: NoArgs):
    r = dbt_runner.run([{k: v for k, v in x.items() if not k.startswith("_")} for x in env.layers["bronze"]])
    if r.get("available"):
        env.tech_used.add("dbt")
    return {"available": r.get("available"), "passed": r.get("passed"), "tests_run": len(r.get("results", [])),
            "failures": r.get("failures", []), **({"note": r["note"]} if r.get("note") else {})}


def t_pandera_check(env, a: PanderaCheck):
    import validator as v
    rows = env.layers[a.layer]
    fails = v._contract("bronze" if a.layer == "raw" else a.layer, rows)
    env.tech_used.add("pandera")
    return {"layer": a.layer, "contract_failures": fails[:15], "passed": not fails}


def _mutation(fn):
    def run(env: PipelineEnv, a):
        applied = fn(env, a)
        env.mutations.append({"tool": fn.__name__, "args": shrink(a.model_dump())})
        v = validator.validate(env)
        out = {"applied": applied, "row_counts": {k: len(x) for k, x in env.layers.items()}, "validator": validator.summary(v)}
        if v["passed"]:  # canary: would the next batch, run through the same stage configuration, pass too?
            out["next_batch_dry_run"] = {"would_pass": env.fresh_run_passes(validator.validate)}
        return out
    return run


@_mutation
def t_rerun_stage(env, a: RerunStage):
    return env.rerun_stage(a.stage)


@_mutation
def t_patch_stage(env, a: PatchStage):
    check_sql(a.sql)  # same read-only guard as duckdb_query
    return env.patch_stage(a.stage, a.sql, a.table)


@_mutation
def t_repair_edits(env, a: RepairEdits):
    return env.repair_edits(a.layer, a.edits)


class Tool:
    def __init__(self, name, roles, mutating, model, sig, does, fn):
        self.name, self.roles, self.mutating, self.model, self.sig, self.does, self.fn = name, roles, mutating, model, sig, does, fn


ALL = ("detective", "recovery")
TOOLS: dict[str, Tool] = {t.name: t for t in [
    Tool("get_run_state", ALL, False, NoArgs, "{}", "Stage statuses, row counts per stage, pages returned vs expected, latest validator verdict.", t_get_run_state),
    Tool("get_stage_logs", ALL, False, GetStageLogs, '{"stage": "extract|bronze|silver|gold", "n": 20}', "Recent log lines of one pipeline stage.", t_get_stage_logs),
    Tool("get_schema", ALL, False, GetSchema, '{"layer": "raw|bronze|silver|gold_terms|gold_leaders"}', "Columns, observed value types and contract differences for a layer.", t_get_schema),
    Tool("duckdb_query", ALL, False, RunSql, '{"query": "SELECT ..."}', "Read-only DuckDB SQL (single SELECT/WITH, 40 rows max) over tables: " + "; ".join(f"{k} ({v})" for k, v in SCHEMA_SQL.items()), t_run_sql),
    Tool("polars_profile", ALL, False, ProfileBatch, '{"layer": "...", "columns": ["rank"]}', "Polars profile: type mix, nulls, distinct counts, padded text, duplicates, rows per page.", t_profile_batch),
    Tool("pandera_check", ALL, False, PanderaCheck, '{"layer": "raw|bronze|silver|gold_terms|gold_leaders"}', "Pandera data-contract check of a layer: failing columns/checks with counts.", t_pandera_check),
    Tool("compare_to_source", ALL, False, CompareToSource, '{"layer": "bronze|silver|gold_terms|gold_leaders"}', "Diff of a layer against the authoritative source snapshot (re-read from BigQuery): missing/unexpected/duplicate keys and per-column value mismatches.", t_compare_to_source),
    Tool("run_dbt_test", ALL, False, NoArgs, "{}", "Runs the dbt project (models + tests) on the current bronze rows in a sandbox. Slow; use sparingly.", t_run_dbt_test),
    Tool("rerun_stage", ("recovery",), True, RerunStage, '{"stage": "extract|bronze|silver|gold"}', "Rerun one stage with the code currently deployed for it; downstream stages recompute.", t_rerun_stage),
    Tool("duckdb_patch", ("recovery",), True, PatchStage, '{"stage": "extract|bronze|silver|gold", "table": "gold_terms|gold_leaders (gold only)", "sql": "SELECT ... FROM stage_output", "explain": "one plain sentence: what you corrected and how"}',
         "Deploy a corrective DuckDB SELECT for a stage. The stage's code and any defective step already deployed in it keep running and you cannot remove them: your SELECT receives the stage's damaged output as table `stage_output` and must return the corrected rows (keep every column the next stage expects). Write real cleaning logic from the evidence. It replaces your previous correction for that stage; `SELECT * FROM stage_output` corrects nothing. Downstream recomputes.", t_patch_stage),
    Tool("submit_diagnosis", ("detective",), False, SubmitDiagnosis, '{"root_cause": "...", "affected_stage": "extract|bronze|silver|gold", "evidence": ["..."], "confidence": 0.7}', "Finish the investigation with an evidence-backed diagnosis.", None),
    Tool("submit_recovery", ("recovery",), False, SubmitRecovery, '{"summary": "..."}', "Finish recovery; the validator, not this message, decides whether it worked.", None),
]}


class Toolkit:
    def __init__(self, env: PipelineEnv):
        self.env = env
        self.trace: list[dict] = []
        self._cache: dict = {}

    def specs(self, role: str) -> list[dict]:
        return [{"tool": t.name, "args": t.sig, "does": t.does, "changes_state": t.mutating} for t in TOOLS.values() if role in t.roles]

    def call(self, role: str, name: str, args: dict | None, *, agent_step: int | None = None) -> dict:
        t0 = time.monotonic()
        tool = TOOLS.get(name)
        rec = {"seq": len(self.trace) + 1, "agent": role, "tool": name, "args": shrink(args or {}), "step": agent_step}
        try:
            if tool is None or role not in tool.roles or tool.fn is None:
                raise PermissionError(f"tool '{name}' is not available to the {role} agent")
            parsed = tool.model(**(args or {}))
            key = (name, json.dumps(parsed.model_dump(), sort_keys=True, default=str), self.env.version)
            if not tool.mutating and key in self._cache:
                result, rec["cached"] = self._cache[key], True
            else:
                result = shrink(tool.fn(self.env, parsed))
                if not tool.mutating:
                    self._cache[key] = result
            rec.update(ok=True, mutating=tool.mutating)
            if tool.mutating:
                rec["validator_passed"] = result["validator"]["passed"]
            text = json.dumps(result, default=str)
            if len(text) > MAX_RESULT_CHARS:
                result = {"truncated": True, "preview": text[:MAX_RESULT_CHARS]}
            rec["result_preview"] = json.dumps(result, default=str)[:300]
        except (ValidationError, ValueError, PermissionError, TypeError, KeyError) as exc:
            msg = (exc.errors()[0]["msg"] + " (" + ".".join(map(str, exc.errors()[0]["loc"])) + ")") if isinstance(exc, ValidationError) else str(exc)[:240]
            result = {"error": msg}
            rec.update(ok=False, mutating=bool(tool and tool.mutating), result_preview=json.dumps(result)[:300])
        except Exception as exc:  # DuckDB / Polars runtime errors surface as tool errors, never crash the loop
            result = {"error": f"{type(exc).__name__}: {str(exc)[:200]}"}
            rec.update(ok=False, mutating=bool(tool and tool.mutating), result_preview=json.dumps(result)[:300])
        rec["duration_ms"] = round((time.monotonic() - t0) * 1000)
        self.trace.append(rec)
        return result
