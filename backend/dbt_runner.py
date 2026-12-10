"""Run the real dbt project (analytics/) against a batch on a throw-away DuckDB file.

dbt executes the Silver/Gold models and their tests; nothing here touches
Postgres or the committed analytics/ directory.
"""
from __future__ import annotations

import importlib.util
import os
import shutil
import tempfile
import threading
from pathlib import Path
from engineering_tools import bulk_insert

ANALYTICS = Path(__file__).resolve().parents[1] / "analytics"
_lock = threading.Lock()  # dbt's programmatic runner is not re-entrant
FIELDS = ("id", "refresh_date", "region", "region_id", "term", "week", "rank", "score")


def available() -> bool:
    try:
        return all(importlib.util.find_spec(m) for m in ("dbt.cli.main", "dbt.adapters.duckdb", "duckdb"))
    except (ImportError, ValueError):
        return False


def _text(v):
    return None if v is None else str(v)


def run(bronze_rows, command="build") -> dict:
    """Execute dbt on `bronze_rows`; returns {'available','passed','results','failures'}."""
    if not available():
        return {"available": False, "passed": None, "results": [], "failures": [], "note": "dbt-core/dbt-duckdb not installed"}
    import duckdb
    os.environ.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "False")
    with _lock, tempfile.TemporaryDirectory(ignore_cleanup_errors=True, prefix="pa_dbt_") as tmp:
        tmp = Path(tmp)
        project = tmp / "project"
        shutil.copytree(ANALYTICS, project, ignore=shutil.ignore_patterns("target", "logs", "*.duckdb", "dbt_packages", "profiles.yml"))
        db = tmp / "batch.duckdb"
        (project / "profiles.yml").write_text(
            "autopilot_analytics:\n  target: local\n  outputs:\n    local:\n      type: duckdb\n"
            f"      path: {db.as_posix()}\n      threads: 1\n", encoding="utf-8")
        with duckdb.connect(str(db)) as con:
            # Text staging keeps type-corrupted rows loadable; the models see typed values.
            con.execute("CREATE TABLE raw_text(id VARCHAR, refresh_date VARCHAR, region VARCHAR, region_id VARCHAR, term VARCHAR, week VARCHAR, rank VARCHAR, score VARCHAR)")
            if bronze_rows:
                bulk_insert(con, "raw_text", [tuple(_text(r.get(k)) for k in FIELDS) for r in bronze_rows])
            con.execute("""CREATE TABLE raw_trends AS SELECT id, refresh_date, region, region_id, term, week,
                           try_cast(rank AS INTEGER) AS rank, try_cast(score AS DOUBLE) AS score FROM raw_text""")
        from dbt.cli.main import dbtRunner
        try:
            res = dbtRunner().invoke(["--log-level", "none", "--no-use-colors", command, "--project-dir", str(project), "--profiles-dir", str(project),
                                      "--log-path", str(tmp / "logs"), "--target-path", str(tmp / "target"), "--quiet"])
        except Exception as exc:  # pragma: no cover - defensive
            return {"available": True, "passed": None, "results": [], "failures": [], "note": f"dbt invocation error: {type(exc).__name__}"}
        results, failures = [], []
        for r in (res.result or []):
            status = str(getattr(r.status, "value", r.status))
            name = getattr(r.node, "name", "?")
            results.append({"name": name, "status": status})
            if status in ("fail", "error"):
                failures.append({"name": name, "status": status, "rows_failing": getattr(r, "failures", None)})
        if res.exception and not results:
            return {"available": True, "passed": None, "results": [], "failures": [], "note": f"dbt error: {type(res.exception).__name__}"}
        return {"available": True, "passed": bool(res.success), "results": results, "failures": failures}
