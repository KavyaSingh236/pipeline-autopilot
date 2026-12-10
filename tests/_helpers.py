import os
os.environ.setdefault("LLM_RETRY_SECONDS", "0")
import sys
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'backend'))
import dbt_runner

FAST_DBT = {"available": True, "passed": True, "results": [{"name": "stub", "status": "pass"}], "failures": []}


def fast_dbt():
    """Most tests stub dbt (~5 s per run); test_validator.py runs the real project."""
    return patch.object(dbt_runner, 'run', return_value=dict(FAST_DBT))
