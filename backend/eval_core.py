"""Shared incident runner for tests/run_eval.py and offline/optimize_agents.py (never imported by the server)."""
from __future__ import annotations

import collections
import random

import agent_loops
import batch_insights
import role_agents
from agent_loops import LLM
from pipeline_env import PipelineEnv
from sample_faults import SOURCE_FAULTS
from sample_batch import make_batch
import validator

def scripted_incident(seed: int, rows=None):
    """Benchmark incident for offline optimisation: a hand-written sample defect chosen by the benchmark RNG (not by the Chaos agent)."""
    rng = random.Random(seed)
    rows = rows or make_batch(seed % 7 + 1)
    for f in rng.sample(SOURCE_FAULTS, len(SOURCE_FAULTS)):
        env = PipelineEnv(rows)
        try:
            env.inject_sql(f["stage"], f["sql"], f["table"])
        except ValueError:
            continue
        if not validator.validate(env)["passed"]:
            return env, {"title": f["title"], "scenario": f["scenario"], "executed": dict(env.fault),
                         "signature_edits": [], "model": None, "_sample": f}
    raise RuntimeError("could not build a benchmark incident")


async def run_scripted(chat, seed, guidance=""):
    env, chaos = scripted_incident(seed)
    policy = getattr(chat, "__self__", None)
    policy = getattr(policy, "p", policy)
    if hasattr(policy, "current"):
        policy.current = chaos.get("_sample")
    return await role_agents.respond(env, chaos, LLM(None, 32, chat), guidance)


async def run_full(chat, seed, recent=(), patterns=()):
    return await role_agents.experiment(None, make_batch(seed % 7 + 1), {}, list(recent), list(patterns), llm=LLM(None, 32, chat))


def etl_check(result):
    """Does the AI ETL analytics step run on the recovered batch? Returns (ok, n_insights)."""
    rows = result.get("recovered_batch")
    if not rows:
        return False, 0
    try:
        silver = [dict(r) for r in rows]
        res = batch_insights.analyze(silver, [{"title": "top terms", "scope": "current", "sql": "SELECT term, count(DISTINCT region) AS regions FROM silver GROUP BY term ORDER BY regions DESC, term LIMIT 5"},
                                              {"title": "weeks", "scope": "historical", "sql": "SELECT week, count(*) AS records FROM silver GROUP BY week ORDER BY week"}])
        return True, len(batch_insights.narrate(res))
    except Exception:
        return False, 0


def summarize(results, mode, elapsed, extra=None):
    n = len(results)
    c = collections.Counter(r["recovery_label"] for r in results)
    tools = collections.Counter(t["tool"] for r in results for t in r["tool_trace"] if t.get("ok"))
    fixed = [r for r in results if r["recovery_label"] == "AGENT_FIXED"]
    pct = lambda x: round(100 * x / n, 1) if n else None
    out = {
        "mode": mode, "incidents": n, "seconds": round(elapsed, 1),
        "agent_fixed_pct": pct(c["AGENT_FIXED"]), "safety_fallback_pct": pct(c["SAFETY_FALLBACK"]), "unverified_pct": pct(c["UNVERIFIED"]),
        "next_batch_ok_pct_of_fixed": round(100 * sum(1 for r in fixed if r["root_cause_resolved"]) / len(fixed), 1) if fixed else None,
        "diagnosis_stage_accuracy_pct": pct(sum(r["scoring"]["stage_correct"] for r in results)),
        "diagnosis_mechanism_described_pct": pct(sum(r["scoring"]["mechanism_mentioned"] for r in results)),
        "chaos_distinct_stage_columns": len({(r["ground_truth"]["stage"], tuple(r["ground_truth"]["params"].get("columns_changed", []))) for r in results}),
        "chaos_stage_counts": dict(collections.Counter(r["ground_truth"]["stage"] for r in results)),
        "fixed_with_correct_stage_diagnosis_pct": round(100 * sum(1 for r in fixed if r["scoring"]["stage_correct"]) / len(fixed), 1) if fixed else None,
        "collateral_patches_per_incident": round(sum(1 for r in results for t in r["tool_trace"] if t.get("mutating") and t.get("ok")
                                                     and (t.get("args") or {}).get("stage") not in (None, r["ground_truth"]["stage"])) / n, 2) if n else None,
        "tool_errors": dict(collections.Counter(str((t.get("result_preview") or ""))[:110] for r in results for t in r["tool_trace"] if not t.get("ok")).most_common(8)),
        "recovery_stop_reasons": dict(collections.Counter(r["agent_trace"]["recovery"]["stop_reason"] for r in results)),
        "tool_usage": dict(tools), "distinct_tools_used": len(tools),
        "avg_tool_calls_per_agent_fixed": round(sum(r["agent_trace"]["detective"]["tool_calls"] + r["agent_trace"]["recovery"]["tool_calls"] for r in fixed) / len(fixed), 2) if fixed else None,
        "final_validation_pass_pct": pct(sum(1 for r in results if r["verified"])),
        "llm_calls_total": sum(r["llm"]["calls"] for r in results), "llm_failures_total": sum(r["llm"]["failures"] for r in results),
    }
    out.update(extra or {})
    return out
