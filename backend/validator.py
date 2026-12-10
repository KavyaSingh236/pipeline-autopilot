"""Deterministic, agent-independent validation.

Verdicts come from (1) DuckDB reconciliation against the authoritative source
snapshot, (2) Pandera data contracts per layer and (3) dbt model tests. Nothing
an agent says is ever an input here.
"""
from __future__ import annotations

import json
import math

import dbt_runner
from pipeline_env import FIELDS
from engineering_tools import bulk_insert


def _enc(v):
    return "nan" if isinstance(v, float) and not math.isfinite(v) else json.dumps(v, allow_nan=False)


def _rows(rows, cols):
    return [tuple(_enc(r.get(c)) for c in cols) for r in rows]


def expected_layers(source):
    """Source-derived expected Silver/Gold, computed with plain SQL (independent of stage code)."""
    import duckdb
    with duckdb.connect(":memory:", config={"enable_external_access": "false", "threads": "1"}) as con:
        con.execute("CREATE TABLE src(id VARCHAR, refresh_date VARCHAR, region VARCHAR, region_id VARCHAR, term VARCHAR, week VARCHAR, rank INTEGER, score DOUBLE)")
        bulk_insert(con, "src", [tuple(r[k] for k in FIELDS) for r in source])
        silver = con.execute("""SELECT id, refresh_date, trim(region) AS region, region_id, lower(trim(term)) AS term, week, rank, score
                                FROM src WHERE rank BETWEEN 1 AND 25 ORDER BY id""").fetchall()
        con.execute("CREATE TABLE s AS SELECT id, refresh_date, trim(region) AS region, region_id, lower(trim(term)) AS term, week, rank, score FROM src WHERE rank BETWEEN 1 AND 25")
        terms = con.execute("""SELECT term, count(DISTINCT region)::BIGINT AS regions, round(avg(rank),2) AS avg_rank, min(rank) AS best_rank
                               FROM s GROUP BY term ORDER BY regions DESC, term LIMIT 25""").fetchall()
        leaders = con.execute("""SELECT DISTINCT ON (region) region, term, score
                                 FROM s WHERE rank = 1 ORDER BY region, term, id""").fetchall()
    return {"silver": silver, "gold_terms": terms, "gold_leaders": leaders}


def _contract(layer, rows):
    """Pandera contract; returns a list of {check, column, failures}."""
    import polars as pl
    import pandera.polars as pa
    if layer == "bronze":
        from engineering_tools import inspect
        info = inspect([{k: v for k, v in r.items() if not k.startswith("_")} for r in rows])
        seen = {}
        for f in info.get("contract_failures", []):
            key = (f.get("column"), str(f.get("check")))
            seen[key] = seen.get(key, 0) + 1
        return [{"column": c, "check": k, "failures": n} for (c, k), n in seen.items()]
    if not rows:
        return [{"column": "*", "check": "not_empty", "failures": 1}]
    schemas = {
        "silver": ({"id": pl.String, "refresh_date": pl.String, "region": pl.String, "region_id": pl.String, "term": pl.String,
                    "week": pl.String, "rank": pl.Int64, "score": pl.Float64},
                   {"id": pa.Column(pl.String, unique=True), "rank": pa.Column(pl.Int64, pa.Check.in_range(1, 25)),
                    "region": pa.Column(pl.String, pa.Check.str_matches(r".*\S.*")), "term": pa.Column(pl.String, pa.Check.str_matches(r"^\S(.*\S)?$")),
                    "score": pa.Column(pl.Float64, nullable=True)}),
        "gold_terms": ({"term": pl.String, "regions": pl.Int64, "avg_rank": pl.Float64, "best_rank": pl.Int64},
                       {"term": pa.Column(pl.String, unique=True), "regions": pa.Column(pl.Int64, pa.Check.ge(1)),
                        "avg_rank": pa.Column(pl.Float64, pa.Check.in_range(1, 25)), "best_rank": pa.Column(pl.Int64, pa.Check.in_range(1, 25))}),
        "gold_leaders": ({"region": pl.String, "term": pl.String, "score": pl.Float64}, {"region": pa.Column(pl.String, unique=True)}),
    }
    schema, cols = schemas[layer]
    try:
        df = pl.DataFrame(rows, schema=schema, strict=False)
        pa.DataFrameSchema(cols).validate(df, lazy=True)
        return []
    except pa.errors.SchemaErrors as exc:
        out = {}
        for f in exc.failure_cases.to_dicts():
            key = (f.get("column"), str(f.get("check")))
            out[key] = out.get(key, 0) + 1
        return [{"column": c, "check": k, "failures": n} for (c, k), n in out.items()]
    except Exception as exc:  # a layer that cannot even be typed is a failed contract
        return [{"column": "*", "check": f"typing:{type(exc).__name__}", "failures": 1}]


def validate(env, full: bool = False) -> dict:
    """Validate the environment's current layers. `full=True` also runs the dbt project."""
    import duckdb
    env.tech_used.update({"duckdb", "pandera", "polars"})
    L = env.layers
    bronze = [{k: v for k, v in r.items() if not k.startswith("_")} for r in L["bronze"]]
    findings = []

    def add(layer, check, detail, count=1):
        findings.append({"layer": layer, "check": check, "detail": detail, "count": count})

    with duckdb.connect(":memory:", config={"enable_external_access": "false", "threads": "1"}) as con:
        cols = list(FIELDS)
        con.execute("CREATE TABLE src(" + ",".join(f"{c} VARCHAR" for c in cols) + ")")
        con.execute("CREATE TABLE brz(" + ",".join(f"{c} VARCHAR" for c in cols) + ")")
        q = ",".join("?" * len(cols))
        bulk_insert(con, "src", _rows(env.source, cols))
        if bronze:
            bulk_insert(con, "brz", _rows(bronze, cols))
        n_src, n_brz = len(env.source), len(bronze)
        if n_brz != n_src:
            add("bronze", "row_count_vs_source", f"bronze has {n_brz} rows; source snapshot has {n_src}", abs(n_src - n_brz))
        dup = con.execute("SELECT count(*) FROM (SELECT id FROM brz GROUP BY id HAVING count(*)>1)").fetchone()[0]
        if dup:
            add("bronze", "unique_id", f"{dup} ids appear more than once", dup)
        missing = con.execute("SELECT count(*) FROM (SELECT id FROM src EXCEPT SELECT id FROM brz)").fetchone()[0]
        if missing:
            add("bronze", "source_ids_present", f"{missing} source ids are absent from bronze", missing)
        unexpected = con.execute("SELECT count(*) FROM (SELECT id FROM brz EXCEPT SELECT id FROM src)").fetchone()[0]
        if unexpected:
            add("bronze", "no_unknown_ids", f"{unexpected} bronze ids do not exist in the source snapshot", unexpected)
        for c in cols[1:]:
            n = con.execute(f"SELECT count(*) FROM src s JOIN (SELECT DISTINCT id, {c} FROM brz) b USING(id) WHERE s.{c} IS DISTINCT FROM b.{c}").fetchone()[0]
            if n:
                add("bronze", f"values_match_source:{c}", f"{n} rows have a '{c}' value that differs from the source snapshot", n)

        exp = expected_layers(env.source)
        silver = L["silver"]
        scols = list(FIELDS)
        con.execute("CREATE TABLE sil(" + ",".join(f"{c} VARCHAR" for c in scols) + ")")
        con.execute("CREATE TABLE sil_x(" + ",".join(f"{c} VARCHAR" for c in scols) + ")")
        if silver:
            bulk_insert(con, "sil", _rows(silver, scols))
        bulk_insert(con, "sil_x", [tuple(_enc(v) for v in row) for row in exp["silver"]])
        d1 = con.execute("SELECT count(*) FROM (SELECT * FROM sil_x EXCEPT ALL SELECT * FROM sil)").fetchone()[0]
        d2 = con.execute("SELECT count(*) FROM (SELECT * FROM sil EXCEPT ALL SELECT * FROM sil_x)").fetchone()[0]
        if len(silver) != len(exp["silver"]):
            add("silver", "row_count_vs_source", f"silver has {len(silver)} rows; {len(exp['silver'])} expected from source", abs(len(silver) - len(exp["silver"])))
        if d1 or d2:
            add("silver", "content_vs_source", f"{d1} expected silver rows missing or different, {d2} unexpected rows present", d1 + d2)

        t = {r["term"]: r for r in L["gold_terms"]}
        et = {r[0]: r for r in exp["gold_terms"]}
        bad_terms = sum(1 for k in set(t) | set(et) if k not in t or k not in et or t[k]["regions"] != et[k][1]
                        or abs(t[k]["avg_rank"] - float(et[k][2])) > 0.011 or t[k]["best_rank"] != et[k][3])
        if bad_terms:
            add("gold", "gold_terms_vs_source", f"{bad_terms} gold_terms rows differ from the aggregation recomputed from source", bad_terms)
        ld = {r["region"]: (r["term"], r["score"]) for r in L["gold_leaders"]}
        el = {r[0]: (r[1], r[2]) for r in exp["gold_leaders"]}
        bad_lead = sum(1 for k in set(ld) | set(el) if ld.get(k) != el.get(k))
        if bad_lead:
            add("gold", "gold_region_leaders_vs_source", f"{bad_lead} region leader rows differ from source-derived leaders", bad_lead)

    for layer, rows in (("bronze", L["bronze"]), ("silver", silver), ("gold_terms", L["gold_terms"]), ("gold_leaders", L["gold_leaders"])):
        for f in _contract(layer, rows):
            if f["check"] == "not_empty" and layer in exp and not exp[layer]:
                continue  # the source itself yields no rows for this table in this batch (e.g. no rank-1 term), so empty is correct
            add(layer.split("_")[0], f"pandera:{f['column']}", f"contract check {f['check']} failed {f['failures']} time(s)", f["failures"])

    dbt = None
    if full:
        dbt = dbt_runner.run(bronze)
        if dbt["available"]:
            env.tech_used.add("dbt")
            for f in dbt["failures"]:
                add("dbt", f"dbt:{f['name']}", f"dbt {f['status']} on {f['name']}", int(f.get("rows_failing") or 1))
    result = {"passed": not findings, "findings": findings, "engines": sorted({"duckdb", "pandera"} | ({"dbt"} if dbt and dbt["available"] else set())),
              "dbt": None if dbt is None else {k: dbt[k] for k in ("available", "passed", "results", "failures") if k in dbt}}
    if dbt is not None and dbt.get("note"):
        result["dbt"]["note"] = dbt["note"]
    env.last_validation = result
    return result


def summary(result: dict) -> dict:
    """Compact verdict for agent feedback (no row-level answer key)."""
    return {"passed": result["passed"], "failed_checks": [{"layer": f["layer"], "check": f["check"], "detail": f["detail"]} for f in result["findings"][:12]],
            "failed_check_count": len(result["findings"])}
