"""Evaluation harness.  Mock (default) proves plumbing only; --live measures the real LLMs on a small budget.

  python tests/run_eval.py              # 20 incidents, scripted stand-in policy (no API keys, no network)
  python tests/run_eval.py -n 40
  python tests/run_eval.py --live -n 3  # real Groq/Gemini via ai_requests (needs keys in backend/.env); results are reported separately
"""
from __future__ import annotations

import argparse
import os
import sys as _sys
if "--live" not in _sys.argv:
    os.environ.setdefault("LLM_RETRY_SECONDS", "0")
import asyncio
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

import eval_core  # noqa: E402
from mock_policy import MockPolicy  # noqa: E402


async def mock_eval(n: int):
    results, etl = [], []
    for i in range(n):
        r = await eval_core.run_full(MockPolicy(i, "good").chat, i)
        results.append(r)
        etl.append(eval_core.etl_check(r)[0])
    degraded = {}
    for mode in ("down", "wrong_fix", "no_submit"):
        sub = [await eval_core.run_scripted(MockPolicy(100 + i, mode).chat, 100 + i) for i in range(4)]
        degraded[mode] = {"agent_fixed": sum(r["recovery_label"] == "AGENT_FIXED" for r in sub),
                          "safety_fallback": sum(r["recovery_label"] == "SAFETY_FALLBACK" for r in sub),
                          "unverified": sum(r["recovery_label"] == "UNVERIFIED" for r in sub), "of": len(sub)}
    return results, {"ai_etl_analytics_ok_pct": round(100 * sum(etl) / len(etl), 1) if etl else None, "degraded_modes": degraded}


async def live_eval(n: int):
    import os
    import httpx
    from dotenv import load_dotenv
    load_dotenv(ROOT / "backend" / ".env")
    from agent_loops import LLM
    import role_agents
    from sample_batch import make_batch
    results, recent, patterns = [], [], []
    async with httpx.AsyncClient() as client:
        for i in range(n):
            try:
                r = await role_agents.experiment(client, make_batch(i % 7 + 1), {}, recent, patterns, llm=LLM(client, 32))
            except ValueError as exc:
                print(f"incident {i}: skipped ({exc})")
                continue
            results.append(r)
            recent.append(r["title"])
            patterns.append(r.get("signature_edits") or [])
            print(f"incident {i}: {r['recovery_label']} ({r['ground_truth']['mechanism']})")
    return results, {"note": "live providers; small sample, not statistically meaningful"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("-n", type=int, default=None)
    ap.add_argument("--live", action="store_true")
    ap.add_argument("--out", default=str(ROOT / "eval_results.json"))
    a = ap.parse_args()
    n = a.n or (3 if a.live else 20)
    t = time.time()
    results, extra = asyncio.run(live_eval(n) if a.live else mock_eval(n))
    if not results:
        sys.exit("no incidents completed (are API keys set?)" if a.live else "no incidents completed")
    mode = "LIVE (real LLM)" if a.live else "MOCK (scripted stand-in policy: validates plumbing, says nothing about real model quality)"
    summary = eval_core.summarize(results, mode, time.time() - t, extra)
    Path(a.out).write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))
    print(f"\nwrote {a.out}")


if __name__ == "__main__":
    main()
