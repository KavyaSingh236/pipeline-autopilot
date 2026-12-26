"""Latest live ETL execution trace, isolated from incident history."""
from datetime import datetime, timezone
from time import monotonic
from copy import deepcopy
import uuid

_run = {}
_started = 0

def begin(private=False):
    global _run, _started
    _started = monotonic()
    _run = {'private': private, 'id': str(uuid.uuid4()), 'started_at': datetime.now(timezone.utc).isoformat(), 'status':'running', 'events':[], 'stages':{}, 'samples':{}}

def event(stage, message, status='running', **details):
    if not _run: return
    _run['events'].append({'stage':stage,'message':message,'status':status,'time':datetime.now(timezone.utc).isoformat(), **details})
    _run['stages'][stage] = status

def sample(stage, rows):
    if _run: _run['samples'][stage] = [dict(r) for r in rows[:5]]

def finish(status):
    if _run:
        _run.update(status=status, duration_ms=round((monotonic()-_started)*1000))

def snapshot():
    return deepcopy(_run)
