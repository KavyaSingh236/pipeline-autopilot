"""Offline DSPy optimisation of the Recovery agent's guidance. Never imported by the server.

Compares BASELINE guidance against a CANDIDATE on held-out scripted incidents (eval_core.run_scripted), using the
independent validator as the metric. The candidate is written to backend/optimized_repair_instruction.txt ONLY if it
fixes strictly more incidents than baseline.

  python offline/optimize_agents.py --dry-run            # wiring check with the mock policy, no keys, no DSPy loop
  python offline/optimize_agents.py --live               # DSPy proposes the candidate with Groq; needs GROQ_API_KEY + dspy
  python offline/optimize_agents.py --live --candidate-file my_guidance.txt   # compare your own text, no DSPy needed

Live results are NOT verified in this repo's tests.
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))
import eval_core  # noqa: E402
from mock_policy import MockPolicy  # noqa: E402

OUT = ROOT / "backend" / "optimized_repair_instruction.txt"
BASELINE = ""  # empty = the built-in agent prompts only
SEEDS_TRAIN, SEEDS_HELDOUT = range(0, 6), range(100, 108)


async def score(chat_factory, seeds, guidance):
    fixed = 0
    for s in seeds:
        r = await eval_core.run_scripted(chat_factory(s), s, guidance)
        fixed += r["recovery_label"] == "AGENT_FIXED" and r["root_cause_resolved"]
    return fixed


def propose_candidate_dspy(baseline_failures: str) -> str:
    import dspy
    lm = dspy.LM("groq/" + os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile"), api_key=os.environ["GROQ_API_KEY"])
    dspy.configure(lm=lm)
    prop = dspy.ChainOfThought("failure_summary -> guidance: str")
    return prop(failure_summary="Write short, general repair-agent guidance (max 600 chars). Never name specific faults. "
                                "Observed failures: " + baseline_failures).guidance[:1200]


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--live", action="store_true")
    ap.add_argument("--candidate-file")
    a = ap.parse_args()
    if not (a.dry_run or a.live):
        sys.exit("choose --dry-run or --live")
    if a.dry_run:
        factory = lambda s: MockPolicy(s, "good").chat
        cand = "Check the stage logs before choosing a repair; prefer re-running the failed stage over editing rows."
        seeds = list(SEEDS_HELDOUT)[:2]
    else:
        from dotenv import load_dotenv
        load_dotenv(ROOT / "backend" / ".env")
        import httpx
        import ai_requests
        client = httpx.AsyncClient()
        factory = lambda s: (lambda c, sy, u, preferred="groq": ai_requests.chat(client, sy, u, preferred))
        seeds = list(SEEDS_HELDOUT)
        cand = Path(a.candidate_file).read_text() if a.candidate_file else propose_candidate_dspy(
            f"baseline fixed {await score(factory, SEEDS_TRAIN, BASELINE)}/{len(SEEDS_TRAIN)} training incidents")
    base, new = await score(factory, seeds, BASELINE), await score(factory, seeds, cand)
    print(f"held-out incidents={len(seeds)} baseline_fixed={base} candidate_fixed={new} ({'MOCK' if a.dry_run else 'LIVE'})")
    if new > base and not a.dry_run:
        OUT.write_text(cand)
        print("promoted ->", OUT)
    else:
        print("not promoted" + (" (dry run never promotes)" if a.dry_run else " (no strict improvement)"))


if __name__ == "__main__":
    asyncio.run(main())
