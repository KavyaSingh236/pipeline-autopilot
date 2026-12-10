"""Bounded, read-only profiling and data contracts for isolated batches."""
import json
from collections import Counter
from datetime import date
import math


def _lit(v):
    if v is None:
        return 'NULL'
    if isinstance(v, bool):
        return 'TRUE' if v else 'FALSE'
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return repr(v) if math.isfinite(v) else 'NULL'
    return "'" + str(v).replace('\x00', '').replace("'", "''") + "'"


def bulk_insert(con, table, rows, chunk=200):
    """Insert rows as escaped SQL literals. DuckDB's per-value parameter conversion is very slow on some Windows setups."""
    rows = list(rows)
    for i in range(0, len(rows), chunk):
        con.execute(f'INSERT INTO {table} VALUES ' + ','.join('(' + ','.join(_lit(v) for v in r) + ')' for r in rows[i:i + chunk]))


def inspect(rows):
    import duckdb
    import polars as pl
    import pandera.polars as pa
    # Encode heterogeneous values without silently coercing corrupted types.
    fields = ('id','refresh_date','region','region_id','term','week','rank','score')
    def text(v): return v if isinstance(v,str) else None
    frame = pl.DataFrame({
        'row_index': list(range(len(rows))),
        **{k: [text(r.get(k)) for r in rows] for k in fields[:6]},
        'rank': [r.get('rank') if type(r.get('rank')) is int and -(2**63)<=r['rank']<2**63 else None for r in rows],
        'score_valid': [r.get('score') is None or (type(r.get('score')) in (int,float) and math.isfinite(r['score'])) for r in rows],
        'shape_valid': [set(r)==set(fields) for r in rows],
    }, schema={'row_index':pl.Int64, **{k:pl.String for k in fields[:6]}, 'rank':pl.Int64,'score_valid':pl.Boolean,'shape_valid':pl.Boolean})
    schema = pa.DataFrameSchema({
        **{k:pa.Column(pl.String, pa.Check.str_matches(r'.*\S.*'), nullable=False) for k in fields[:6]},
        'rank':pa.Column(pl.Int64,pa.Check.in_range(1,25)),
        'score_valid':pa.Column(pl.Boolean,pa.Check.eq(True)),
        'shape_valid':pa.Column(pl.Boolean,pa.Check.eq(True)),
    })
    failures=[]
    try: schema.validate(frame,lazy=True)
    except pa.errors.SchemaErrors as exc:
        failures=json.loads(json.dumps(exc.failure_cases.to_dicts()[:24],default=str))
    # Fixed SQL, no model-generated SQL or external access.
    with duckdb.connect(':memory:',config={'enable_external_access':'false','threads':'1','memory_limit':'64MB'}) as con:
        con.execute('CREATE TABLE ids (row_index INTEGER, id VARCHAR)')
        if rows: bulk_insert(con, "ids", [(i,text(r.get('id'))) for i,r in enumerate(rows)])
        duplicates=con.execute('SELECT id,count(*) FROM ids GROUP BY id HAVING count(*)>1 ORDER BY id LIMIT 12').fetchall()
    return {'engines':['polars','pandera','duckdb'],'rows':frame.height,'null_counts':frame.null_count().to_dicts()[0], 'contract_failures':failures,'duplicate_ids':duplicates}


def evidence(rows):
    try: return inspect(rows)
    except ImportError: return {'engines':[], 'status':'optional engineering dependencies unavailable'}
