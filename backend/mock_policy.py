"""Scripted stand-in for the LLM, used ONLY by tests and the offline eval harness.

It reads the same tool results a real model would see and answers in the same JSON
protocol, so it exercises the plumbing (loops, tools, validator, fallback labelling)
without API quota. Numbers produced with it say nothing about real model quality.
"""
from __future__ import annotations

import json
import random
import re

from sample_faults import SOURCE_FAULTS


class MockPolicy:
    def __init__(self, seed: int = 0, mode: str = "good"):
        """mode: good | down (provider unavailable) | wrong_fix (repairs the wrong thing) | no_submit (investigates forever)."""
        self.rng = random.Random(seed)
        self.mode = mode
        self.calls = 0
        self.current = None   # the sample defect being handled (mock only: it stands in for the engineering a real model would do)

    async def chat(self, client, system, user, preferred="groq"):
        self.calls += 1
        if self.mode == "down":
            return None, None
        data = json.loads(user)
        s = system.lower()
        if "chaos engineer" in s:
            return self._chaos(data), "mock/chaos"
        if "investigator" in s:
            return self._detective(data), "mock/detective"
        if "panel of three" in s:
            return self._council(data), "mock/council"
        if "repairing" in s:
            return self._recovery(data), "mock/recovery"
        if "etl analytics engineer" in s:
            return {"tools": ["term_strength", "regional_coverage"], "explanation": "mock selection"}, "mock/etl"
        return None, None

    # ---------------------------------------------------------------- chaos
    def _chaos(self, d):
        """Mock-only: picks from sample_faults (the live Chaos agent invents its own defect)."""
        recent = {str(t).casefold() for t in d.get("recent_incidents", [])}
        pool = [f for f in SOURCE_FAULTS if f["title"].casefold() not in recent]
        f = self.rng.choice(pool or SOURCE_FAULTS)
        self.current = f
        return {k: f[k] for k in ("title", "scenario", "stage", "table", "sql")}

    def _council(self, d):
        """Mock-only: one wrong candidate and one that cleans nothing precede the right one, so candidate testing is exercised."""
        stage = d.get("stage") or "extract"
        fix = (self.current or {}).get("fix")
        cands = [{"hypothesis": "wrong guess", "sql": "SELECT * FROM stage_output WHERE 1=0", "explain": "drops everything"},
                 {"hypothesis": "identity", "sql": "SELECT * FROM stage_output", "explain": "no change"}]
        if fix and self.mode == "good":
            cands.append({"hypothesis": f"Undo the damage in {stage}", "sql": fix,
                          "explain": f"Reversed the damage in the {stage} data: " + str((self.current or {}).get("title", "defect")).lower()})
        return {"candidates": cands[::-1] if self.rng.random() < .5 else cands}

    # ---------------------------------------------------------------- helpers
    @staticmethod
    def _results(data, tool):
        out = []
        for step in data.get("history", []):
            for c in step.get("calls", []):
                if c.get("tool") == tool and isinstance(c.get("result"), dict):
                    out.append((c.get("args") or {}, c["result"]))
        return out

    @staticmethod
    def _text(data):
        return json.dumps(data.get("history", []))

    # ---------------------------------------------------------------- detective
    def _detective(self, d):
        h = d.get("history", [])
        if self.mode == "no_submit":
            return {"hypothesis": "still looking", "calls": [{"tool": "get_run_state", "args": {}}]}
        if not h:
            return {"hypothesis": "Check stage logs for unexpected row-count changes.", "calls": [{"tool": "get_stage_logs", "args": {"stage": s, "n": 40}} for s in ("extract", "bronze", "silver")]}
        if len(h) == 1:
            return {"hypothesis": "Check gold and compare layers with the source.", "calls": [{"tool": "get_stage_logs", "args": {"stage": "gold", "n": 40}},
                                                                                      {"tool": "compare_to_source", "args": {"layer": "bronze"}}, {"tool": "compare_to_source", "args": {"layer": "silver"}}]}
        logs = {a.get("stage"): _latest("\n".join(r.get("lines", []))) for a, r in self._results(d, "get_stage_logs")}
        stage, ev = None, []
        for s in ("extract", "bronze", "silver", "gold"):
            m = re.search(r"post_step\[[^\]]*\]: rows_in=\d+ rows_out=\d+", logs.get(s, ""))
            if m:
                stage, ev = s, [f"{s} log shows an extra post-processing step: {m.group(0)}"]
                break
        stage = stage or "bronze"
        bronze = next((r for a, r in self._results(d, "compare_to_source") if a.get("layer") == "bronze"), {})
        if bronze.get("field_mismatches"):
            ev.append(f"bronze values differ from source in {list(bronze['field_mismatches'])}")
        if bronze.get("missing_keys", {}).get("count"):
            ev.append(f"{bronze['missing_keys']['count']} source ids missing in bronze")
        why = f"A post-processing step in the {stage} stage changes its output relative to its input (see log row counts and source comparison)."
        return {"hypothesis": why, "calls": [{"tool": "submit_diagnosis", "args": {"root_cause": why, "affected_stage": stage, "evidence": ev or ["validator findings"], "confidence": 0.6}}]}

    # ---------------------------------------------------------------- recovery
    def _recovery(self, d):
        h = d.get("history", [])
        if self.mode == "no_submit":
            return {"hypothesis": "wait", "calls": [{"tool": "get_run_state", "args": {}}]}
        if self.mode == "wrong_fix":
            return {"hypothesis": "patch a record", "calls": [{"tool": "repair_edits", "args": {"layer": "bronze", "edits": [{"op": "set", "index": 0, "field": "rank", "value": 1}]}}]} if len(h) < 2 \
                else {"hypothesis": "done", "calls": [{"tool": "submit_recovery", "args": {"summary": "patched"}}]}
        diag = d["incident"].get("diagnosis") or {}
        stage = diag.get("affected_stage") or "bronze"
        if not h:
            return {"hypothesis": f"Confirm the {stage} step is the cause.", "calls": [{"tool": "get_stage_logs", "args": {"stage": stage, "n": 20}}]}
        last = h[-1]
        res = [c["result"] for c in last.get("calls", []) if isinstance(c.get("result"), dict) and "validator" in c["result"]]
        if res and res[-1]["validator"].get("passed") and res[-1].get("next_batch_dry_run", {}).get("would_pass", True):
            return {"hypothesis": "validator and next-batch dry run passed", "calls": [{"tool": "submit_recovery", "args": {"summary": "corrected the stage step; verified"}}]}
        fix = (self.current or {}).get("fix") or "SELECT * FROM stage_output"
        calls = [{"tool": "duckdb_patch", "args": {"stage": stage, "sql": fix, "explain": f"Reversed the damage in the {stage} data: " + str((self.current or {}).get("title", "defect")).lower()}}]
        return {"hypothesis": f"Clean the damaged {stage} output so it matches the evidence.", "calls": calls}


def _latest(block: str) -> str:
    runs = [int(x) for x in re.findall(r"\[run (\d+)\]", block)]
    if not runs:
        return block
    top = max(runs)
    return "\n".join(l for l in block.splitlines() if l.startswith(f"[run {top}]"))


def _unmatched(line_block: str) -> bool:
    for a, b in re.findall(r"matched (\d+)/(\d+) rows", line_block)[-1:]:
        return int(a) < int(b)
    return False
