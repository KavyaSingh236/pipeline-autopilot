"""Load an explicitly supplied local source snapshot for dbt, never production."""
import json,sys
from pathlib import Path
import duckdb
rows=json.loads(Path(sys.argv[1]).read_text())
with duckdb.connect(str(Path(__file__).resolve().parents[1]/'analytics'/'benchmark.duckdb')) as con:
    con.execute('CREATE OR REPLACE TABLE raw_trends(id VARCHAR, refresh_date VARCHAR, region VARCHAR, region_id VARCHAR, term VARCHAR, week VARCHAR, rank INTEGER, score DOUBLE)')
    if rows: con.executemany('INSERT INTO raw_trends VALUES (?,?,?,?,?,?,?,?)', [tuple(r[k] for k in ('id','refresh_date','region','region_id','term','week','rank','score')) for r in rows])
