"""AI ETL analytics: the AI writes its own read-only DuckDB queries for each batch; there is no catalogue.

The AI sees the batch profile and the `silver` schema, writes up to five SELECT/WITH queries (tagged current or historical),
and they run in an in-memory DuckDB sandbox (no external access, row cap). A second AI call turns the returned rows into
plain-English insights; any sentence containing a number that is not in the returned rows is dropped. Mandatory
Silver/Gold transformations stay deterministic (dbt models) and are validated independently.
"""
import json
import re

from engineering_tools import bulk_insert

MAX_QUERIES = 5
SILVER_SCHEMA = ("silver(region VARCHAR, term VARCHAR, week VARCHAR iso date, rank INTEGER where 1 is best, score DOUBLE nullable). "
                 "The batch can hold several weeks: the latest week is max(week); earlier weeks are the historical context.")
SCOPES = {"current": "current batch", "historical": "historical weeks"}
SQL_BANNED = re.compile(r"\b(insert|update|delete|drop|create|alter|attach|detach|copy|pragma|install|load|export|import|call|set|reset|vacuum|truncate|read_\w+|glob|use|execute)\b", re.I)
PLAN_SYSTEM = ("You are the ETL analytics engineer. From the batch profile, write up to five different read-only DuckDB SELECT/WITH queries over table "
               + SILVER_SCHEMA + " that reveal something useful about THIS batch: what is strong, emerging or declining, how this week compares with earlier weeks, "
               "regional spikes, data-quality signals. Tag each as scope current or historical. Return JSON only: "
               '{"queries": [{"title": "...", "scope": "current|historical", "sql": "SELECT ..."}], "explanation": "one sentence"}. '
               "One statement each, no comments. Mandatory normalization, aggregation and validation are separate and deterministic. Never invent data.")
EXPLAIN_SYSTEM = ("You write short plain-English analytics insights for a data team. Use ONLY the query results provided; every number you write must appear in them. "
                  'Return JSON only: {"insights": [{"scope": "current|historical", "text": "one sentence"}]} with at most 6 insights.')


def check_custom_sql(sql):
    q = str(sql).strip().rstrip(';').strip()
    if not 8 <= len(q) <= 1200 or ';' in q or '--' in q or '/*' in q:
        raise ValueError('query must be one comment-free statement of 8-1200 characters')
    if not re.match(r'(?is)^(select|with)\b', q) or SQL_BANNED.search(q):
        raise ValueError('only read-only SELECT / WITH queries over the silver table are allowed')
    return q


def clean_plan(plan):
    """Validate the AI plan: returns [{title, scope, sql}] (invalid items are dropped)."""
    items = plan.get("queries") if isinstance(plan, dict) else None
    out = []
    for c in (items if isinstance(items, list) else [])[:MAX_QUERIES]:
        if isinstance(c, dict) and c.get("sql"):
            out.append({"title": str(c.get("title") or f"query {len(out) + 1}")[:60], "scope": c.get("scope") if c.get("scope") in SCOPES else "current", "sql": str(c["sql"])[:1200]})
    return out


def analyze(rows, custom=()):
    """Run the AI-written queries over silver; returns {name: {sql, scope, rows | error}}."""
    import duckdb
    import polars as pl
    frame = pl.DataFrame(rows).select('region', 'term', 'week', 'rank', 'score').with_columns(
        pl.col('region').str.strip_chars(), pl.col('term').str.strip_chars().str.to_lowercase(), pl.col('score').cast(pl.Float64))
    results = {}
    with duckdb.connect(':memory:', config={'enable_external_access': 'false', 'threads': '1', 'memory_limit': '64MB'}) as con:
        con.execute('CREATE TABLE silver(region VARCHAR, term VARCHAR, week VARCHAR, rank INTEGER, score DOUBLE)')
        if frame.height:
            bulk_insert(con, "silver", frame.rows())
        for i, item in enumerate(list(custom)[:MAX_QUERIES]):
            name = f'{i + 1}. {str(item.get("title") or "query")[:60]}'
            scope = item.get("scope") if item.get("scope") in SCOPES else "current"
            try:
                q = check_custom_sql(item.get('sql'))
                cur = con.execute(f'SELECT * FROM ({q}) AS q LIMIT 20'); cols = [x[0] for x in cur.description]
                results[name] = {'sql': q, 'scope': scope, 'rows': [dict(zip(cols, r)) for r in cur.fetchall()]}
            except Exception as exc:  # a bad AI query degrades to a recorded note, never an ETL failure
                results[name] = {'sql': str(item.get('sql'))[:300], 'scope': scope, 'error': f'{type(exc).__name__}: {str(exc)[:120]}', 'rows': []}
    return results


def _v(v):
    return f'{v:.2f}'.rstrip('0').rstrip('.') if isinstance(v, float) else str(v)


def narrate(results):
    """Deterministic plain-English fallback grounded in the returned rows. Returns [{scope, name, text}]."""
    out = []
    for name, res in results.items():
        title = name.split('. ', 1)[-1]
        scope = SCOPES.get(res.get('scope'), 'current batch')
        if res.get('error'):
            out.append({'scope': scope, 'name': name, 'text': f'AI-written query "{title}" failed ({res["error"]}); no insight recorded.'})
        elif res.get('rows'):
            sample = '; '.join(', '.join(f'{k}={_v(v)}' for k, v in r.items()) for r in res['rows'][:3])
            out.append({'scope': scope, 'name': name, 'text': f'{title}: {len(res["rows"])} row(s). {sample}'})
        else:
            out.append({'scope': scope, 'name': name, 'text': f'{title}: no rows (for example, historical queries need at least two weeks of data).'})
    return out


def _grounded(text, evidence):
    return all(n in evidence for n in re.findall(r'\d+(?:\.\d+)?', text))


async def explain(chat, client, results):
    """One AI call turns the query results into insights; ungrounded sentences are dropped; falls back to `narrate`."""
    base = narrate(results)
    ok = {k: {'scope': v['scope'], 'rows': v['rows'][:8]} for k, v in results.items() if v.get('rows') and not v.get('error')}
    if not ok:
        return base
    out, _ = await chat(client, EXPLAIN_SYSTEM, json.dumps(ok, default=str), preferred='gemini')
    items = out.get('insights') if isinstance(out, dict) else None
    if not isinstance(items, list):
        return base
    evidence = json.dumps(ok, default=str) + ' '.join(_v(v) for r in ok.values() for row in r['rows'] for v in row.values())
    good = [{'scope': SCOPES.get(i.get('scope'), 'current batch'), 'name': 'ai_insight', 'text': str(i['text'])[:300]}
            for i in items[:6] if isinstance(i, dict) and i.get('text') and _grounded(str(i['text']), evidence)]
    return good or base
