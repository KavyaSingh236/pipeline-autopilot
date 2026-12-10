"""Executable pipeline environment for chaos, investigation and recovery.

The whole batch runs through four real stages (extract -> bronze -> silver -> gold).
There is NO catalogue of faults: the Chaos agent writes its own post-processing SQL step for a stage
(a "deployed bug"), the environment really runs it, and the ground truth is whatever that step changed.
Agents see only observable state (logs, tables, reconciliation reports). The authoritative source is the
upstream BigQuery snapshot of the batch.
"""
from __future__ import annotations

import datetime as _dt
import decimal
import math
import threading
from collections import Counter
from copy import deepcopy

import data_source as ds
from edits import apply_edits, canonical  # noqa: F401  (canonical re-exported)
from engineering_tools import bulk_insert

FIELDS = tuple(ds.EXPECTED)
STAGES = ("extract", "bronze", "silver", "gold")
GOLD_TABLES = ("gold_terms", "gold_leaders")
TEXT_FIELDS = ("id", "refresh_date", "region", "region_id", "term", "week")
STAGE_TABLE = {"extract": "raw", "bronze": "bronze", "silver": "silver"}


def _is_num(v):
    return type(v) in (int, float) and math.isfinite(v)


def _py(v):
    if isinstance(v, (_dt.date, _dt.datetime)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return float(v)
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    return str(v)


def run_step(sql: str, rows: list[dict]) -> list[dict]:
    """Run a read-only SELECT over `stage_output` (the stage's rows) in a sandboxed DuckDB and return the new rows."""
    import duckdb
    from toolkit import check_sql
    q = check_sql(sql)
    if not rows:
        return []
    cols = list(dict.fromkeys(k for r in rows for k in r))
    kinds = {}
    for c in cols:
        vals = [r.get(c) for r in rows if r.get(c) is not None]
        if vals and all(type(v) is int for v in vals):
            kinds[c] = "BIGINT"
        elif vals and all(_is_num(v) for v in vals):
            kinds[c] = "DOUBLE"
        else:
            kinds[c] = "VARCHAR"
    with duckdb.connect(":memory:", config={"enable_external_access": "false", "threads": "1", "memory_limit": "256MB"}) as con:
        con.execute("CREATE TABLE stage_output(" + ", ".join(f'"{c}" {t}' for c, t in kinds.items()) + ")")
        bulk_insert(con, "stage_output", [tuple(None if r.get(c) is None else (str(r[c]) if kinds[c] == "VARCHAR" else r[c]) for c in cols) for r in rows])
        cur = con.execute(f"SELECT * FROM ({q}) AS step LIMIT {4 * len(rows) + 50}")
        names = [d[0] for d in cur.description]
        out = [{n: _py(v) for n, v in zip(names, row)} for row in cur.fetchall()]
    if "_page" in cols:
        for r in out:
            r.setdefault("_page", 0)
    return out


def _diff(before, after):
    """Ground-truth description of what a step changed (evaluation only)."""
    key = "id" if before and "id" in before[0] else None
    out = {"rows_before": len(before), "rows_after": len(after)}
    changed = set()
    if key:
        b = {r.get(key): r for r in before}
        a = {r.get(key): r for r in after}
        out["rows_removed"] = len([k for k in b if k not in a])
        out["rows_added"] = len([k for k in a if k not in b])
        out["duplicate_keys_after"] = sum(n - 1 for n in Counter(r.get(key) for r in after).values() if n > 1)
        for k, ar in a.items():
            br = b.get(k)
            if br:
                changed |= {c for c in set(ar) | set(br) if not c.startswith("_") and ar.get(c) != br.get(c)}
    else:
        for br, ar in zip(before, after):
            changed |= {c for c in set(ar) | set(br) if ar.get(c) != br.get(c)}
    out["columns_changed"] = sorted(changed)
    return out


class PipelineEnv:
    def __init__(self, source_rows, page_size: int = 25):
        if not source_rows:
            raise ValueError("Empty source batch")
        self.source = [{k: r.get(k) for k in FIELDS} for r in deepcopy(source_rows)]
        self.page_size = page_size
        self.pages = max(1, math.ceil(len(self.source) / page_size))
        self.region_names = {}
        for r in self.source:
            self.region_names.setdefault(r["region_id"], str(r["region"]).strip())
        self.steps = {}              # "stage" or "gold:table" -> {"sql", "origin"}  (defective steps deployed upstream; agents cannot remove them)
        self.repairs = {}            # same keys -> {"sql"}: corrective cleaning written by the recovery agent, run on the damaged stage output
        self.logs = {s: [] for s in STAGES}
        self._runs = {s: 0 for s in STAGES}
        self.layers = {}
        self.version = 0
        self.fault = None            # private ground truth
        self.mutations = []          # executed write operations (for the audit trail)
        self.tech_used = set()
        self.last_validation = None
        self._recompute("extract")

    # ------------------------------------------------------------------ logging
    def _log(self, stage, *lines):
        buf = self.logs[stage]
        buf.extend(f"[run {self._runs[stage]}] {line}" for line in lines)
        del buf[:-200]

    def _xform(self, stage, rows, table=None):
        key = stage if table is None else f"{stage}:{table}"
        out = rows
        step, rep = self.steps.get(key), self.repairs.get(key)
        if step:
            self.tech_used.add("duckdb")
            out = run_step(step["sql"], out)
            self._log(stage, f"post_step[{key}]: rows_in={len(rows)} rows_out={len(out)}")
        if rep:
            self.tech_used.add("duckdb")
            n = len(out)
            out = run_step(rep["sql"], out)
            self._log(stage, f"repair_step[{key}]: rows_in={n} rows_out={len(out)}")
        return out

    # ------------------------------------------------------------------ stages
    def _page_rows(self, n):
        return [dict(r) for r in self.source[(n - 1) * self.page_size: n * self.page_size]]

    def _extract(self):
        self._runs["extract"] += 1
        self.tech_used.add("python")
        raw, lines = [], []
        for n in range(1, self.pages + 1):
            rows = self._page_rows(n)
            lines.append(f"page {n}: request_token=tok_{n:03d} rows={len(rows)} http=200 next_token={'tok_%03d' % (n + 1) if n < self.pages else '<none>'}")
            for r in rows:
                r["_page"] = n
                raw.append(r)
        self._log("extract", *lines)
        raw = self._xform("extract", raw)
        cols = sorted({k for r in raw for k in r if k != "_page"})
        self._log("extract", f"response columns: {cols}", f"extraction complete: pages={len({r.get('_page') for r in raw})} rows={len(raw)}")
        return raw

    def _bronze(self, raw):
        self._runs["bronze"] += 1
        self.tech_used.add("python")
        bronze = []
        for r in raw:
            row = {k: r.get(k) for k in FIELDS}
            row["_page"] = r.get("_page", 0)
            bronze.append(row)
        unmapped = sorted({k for r in raw for k in r} - set(FIELDS) - {"_page"})
        missing = sorted(set(FIELDS) - {k for r in raw for k in r})
        lines = []
        if unmapped or missing:
            lines.append(f"WARN unmapped response columns {unmapped}; contract columns absent from response {missing}; loaded as NULL")
        self._log("bronze", *lines, f"bronze load: rows_in={len(raw)} rows_out={len(bronze)}")
        return self._xform("bronze", bronze)

    @staticmethod
    def _row_ok(r):
        return (all(isinstance(r.get(k), str) and r[k].strip() for k in TEXT_FIELDS)
                and type(r.get("rank")) is int and 1 <= r["rank"] <= ds.RANK_MAX
                and (r.get("score") is None or _is_num(r["score"])))

    def _silver(self, bronze):
        import polars as pl
        self._runs["silver"] += 1
        self.tech_used.update({"python", "polars"})
        good = [{k: r[k] for k in FIELDS} for r in bronze if self._row_ok(r)]
        self._log("silver", f"normalize: rows_in={len(bronze)} rows_out={len(good)} dq_rejected={len(bronze) - len(good)}")
        if not good:
            return []
        df = pl.DataFrame(good, schema={"id": pl.String, "refresh_date": pl.String, "region": pl.String, "region_id": pl.String,
                                        "term": pl.String, "week": pl.String, "rank": pl.Int64, "score": pl.Float64}, strict=False)
        df = df.with_columns(pl.col("region").str.strip_chars(" "), pl.col("term").str.strip_chars(" ").str.to_lowercase())
        self._log("silver", f"region_dim join: matched {df.height}/{df.height} rows")
        return self._xform("silver", df.to_dicts())

    def _gold(self, silver):
        import polars as pl
        self._runs["gold"] += 1
        self.tech_used.update({"python", "polars"})
        if not silver:
            self._log("gold", "gold_terms rows_out=0", "gold_region_leaders rows_out=0")
            return [], []
        df = pl.DataFrame(silver)
        terms = (df.group_by("term").agg(pl.col("region").n_unique().cast(pl.Int64).alias("regions"), pl.col("rank").mean().round(2).alias("avg_rank"),
                                        pl.col("rank").min().alias("best_rank"))
                 .sort(["regions", "term"], descending=[True, False]).head(25))
        leaders = (df.filter(pl.col("rank") == 1).sort(["region", "term", "id"]).unique(subset="region", keep="first", maintain_order=True)
                   .select("region", "term", "score").sort("region"))
        self._log("gold", f"gold_terms rows_out={terms.height}", f"gold_region_leaders rows_out={leaders.height}")
        return self._xform("gold", terms.to_dicts(), "gold_terms"), self._xform("gold", leaders.to_dicts(), "gold_leaders")

    def _recompute(self, start):
        i = STAGES.index(start)
        if i <= 0:
            self.layers["raw"] = self._extract()
        if i <= 1:
            self.layers["bronze"] = self._bronze(self.layers["raw"])
        if i <= 2:
            self.layers["silver"] = self._silver(self.layers["bronze"])
        self.layers["gold_terms"], self.layers["gold_leaders"] = self._gold(self.layers["silver"])
        self.version += 1
        self.last_validation = None

    def public_layers(self):
        return {k: [{c: v for c, v in r.items() if not c.startswith("_")} for r in rows] for k, rows in self.layers.items()}

    def _step_key(self, stage, table):
        if stage not in STAGES:
            raise ValueError(f"stage must be one of {STAGES}")
        if stage == "gold":
            table = table or "gold_terms"
            if table not in GOLD_TABLES:
                raise ValueError(f"table must be one of {GOLD_TABLES}")
            return f"gold:{table}", table
        return stage, None

    def _layer_of(self, stage, table):
        return self.layers[table if stage == "gold" else STAGE_TABLE[stage]]

    # ------------------------------------------------------------------ chaos
    def inject_sql(self, stage, sql, table=None):
        """Deploy a Chaos-written post-processing step. It really runs; the ground truth is what it changed."""
        if self.fault is not None:
            raise ValueError("A fault is already active in this environment")
        key, table = self._step_key(stage, table)
        before = [dict(r) for r in self._layer_of(stage, table)]
        prev = self.steps.get(key)
        self.steps[key] = {"sql": sql, "origin": "chaos"}
        try:
            self._recompute(stage)
        except Exception as exc:  # invalid SQL, or the step broke a downstream stage so badly it cannot run
            self._restore(self.steps, key, prev, stage)
            raise ValueError(f"step rejected: {type(exc).__name__}: {str(exc)[:160]}") from exc
        self.fault = {"mechanism": "custom_sql_step", "stage": stage, "params": {"table": table, "sql": sql, **_diff(before, self._layer_of(stage, table))}}
        return deepcopy(self.fault)

    def _restore(self, store, key, prev, stage):
        if prev is None:
            store.pop(key, None)
        else:
            store[key] = prev
        self._recompute(stage)

    def fault_active(self):
        """True while a Chaos-written defect is deployed (agents cannot remove it, only correct its output)."""
        return any(s["origin"] == "chaos" for s in self.steps.values())

    # ------------------------------------------------------------------ recovery operations
    def rerun_stage(self, stage):
        if stage not in STAGES:
            raise ValueError(f"stage must be one of {STAGES}")
        self._recompute(stage)
        self._log(stage, "stage rerun with the deployed code")
        return {"stage": stage}

    def patch_stage(self, stage, sql, table=None):
        """Deploy a corrective cleaning SQL that runs on the stage's (damaged) output; it replaces the agent's previous correction for that stage.
        The defective step itself cannot be removed: the repair must fix its output."""
        key, table = self._step_key(stage, table)
        prev = self.repairs.get(key)
        self.repairs[key] = {"sql": sql}
        try:
            self._recompute(stage)
        except Exception as exc:
            self._restore(self.repairs, key, prev, stage)
            try:
                cols = sorted({k for r in self._layer_of(stage, table)[:50] for k in r})
            except Exception:
                cols = []
            hint = f" In a patch the only table is stage_output; its columns are exactly {cols}." if cols else ""
            raise ValueError(f"patch rejected: {type(exc).__name__}: {str(exc)[:160]}.{hint}") from exc
        return {"stage": stage, "table": table, "rows_after": len(self._layer_of(stage, table))}

    def repair_edits(self, layer, edits):
        if layer not in ("bronze", "silver"):
            raise ValueError("layer must be bronze or silver")
        new = apply_edits(self.layers[layer], edits, max_rows=2000, max_bytes=2_000_000)
        if layer == "bronze":
            for r in new:  # appended rows carry no provenance
                r.setdefault("_page", 0)
        self.layers[layer] = new
        self._runs[layer] += 1
        self._log(layer, f"manual record edits applied: edits={len(edits)} rows_out={len(new)}")
        self._recompute("silver" if layer == "bronze" else "gold")
        return {"layer": layer, "edits": len(edits), "rows_after": len(new)}

    def safety_fallback(self):
        """Last resort: restore the last good checkpoint (the authoritative source rows) by removing every deployed step."""
        self.steps, self.repairs = {}, {}
        self.mutations.append({"tool": "restore_checkpoint", "args": {}})
        self._recompute("extract")

    # ------------------------------------------------------------------ candidate testing
    def probe_patch(self, stage, sql, validate, table=None):
        """Try a corrective SELECT on a throw-away copy of this environment. Never changes the real one.
        Returns {ok, error?, failed_checks?}: ok only if the validator passes now and a dry run of the next batch would pass too."""
        probe = PipelineEnv.__new__(PipelineEnv)
        probe.__dict__.update({k: deepcopy(v) for k, v in self.__dict__.items()})
        try:
            probe.patch_stage(stage, sql, table)
        except Exception as exc:
            return {"ok": False, "error": str(exc)[:240]}
        try:
            res = validate(probe)
            if not res.get("passed"):
                return {"ok": False, "error": "the validator still fails after this correction",
                        "failed_checks": [str(f.get("detail", f))[:160] for f in res.get("findings", [])[:4]]}
            if not probe.fresh_run_passes(validate):
                return {"ok": False, "error": "fixes today's rows but a dry run of the next batch would still fail"}
        except Exception as exc:
            return {"ok": False, "error": f"validation error: {type(exc).__name__}"}
        return {"ok": True}

    # ------------------------------------------------------------------ dry run
    def fresh_run_passes(self, validate):
        """Would tomorrow's batch fail? Re-run every stage from source with the *current* deployed steps."""
        probe = PipelineEnv.__new__(PipelineEnv)
        probe.__dict__.update({k: deepcopy(v) for k, v in self.__dict__.items() if k != "layers"})
        probe.layers, probe.logs = {}, {s: [] for s in STAGES}
        try:
            probe._recompute("extract")
            return validate(probe).get("passed", False)
        except Exception:
            return False
