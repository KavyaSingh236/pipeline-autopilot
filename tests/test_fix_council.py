import asyncio
import json
import unittest
import _helpers  # noqa: F401
import role_agents
import validator
from eval_core import run_scripted
from mock_policy import MockPolicy
from sample_faults import SOURCE_FAULTS
from agent_loops import propose_fault, LLM
from sample_batch import make_batch
from pipeline_env import PipelineEnv

run = asyncio.run


class FixCouncilTests(unittest.TestCase):
    def setUp(self):
        self.patch = _helpers.fast_dbt()
        self.patch.start()
        role_agents.FIX_MEMORY.clear()

    def tearDown(self):
        self.patch.stop()

    def _incident(self, seed=0):
        policy = MockPolicy(seed, "good")
        rows = make_batch(seed % 7 + 1)
        env, chaos = run(propose_fault(LLM(None, 32, policy.chat), rows, {}, [], []))
        return policy, env, chaos

    def test_probe_tries_a_correction_without_touching_the_real_environment(self):
        for seed in range(10):
            policy, env, _ = self._incident(seed)
            fix = policy.current.get("fix")
            if not fix:
                continue
            before = json.dumps(env.layers["bronze"], default=str)
            self.assertTrue(env.probe_patch("extract", fix, validator.validate)["ok"])
            self.assertFalse(env.probe_patch("extract", "SELECT * FROM stage_output", validator.validate)["ok"])
            self.assertFalse(env.probe_patch("extract", "SELECT nope FROM stage_output", validator.validate)["ok"])
            self.assertEqual(json.dumps(env.layers["bronze"], default=str), before)
            self.assertFalse(validator.validate(env)["passed"])  # still damaged: nothing was deployed
            return
        self.fail("no repairable sample defect found")

    def test_council_skips_wrong_candidates_and_deploys_the_first_that_validates(self):
        seen = 0
        for seed in range(12):
            res = run(run_scripted(MockPolicy(seed, "good").chat, seed))
            if res["recovery_label"] != "AGENT_FIXED":
                continue
            seen += 1
            trace = res["agent_trace"]["recovery"]
            self.assertEqual(trace["engine"], "fix_council")
            self.assertIn("passed the independent validator", trace["steps"][0]["hypothesis"])
            deployed = [t for t in res["tool_trace"] if t["mutating"] and t["ok"]]
            self.assertEqual(len(deployed), 1)  # wrong candidates were only ever tested on a copy
            self.assertNotEqual(deployed[0]["args"]["sql"].strip(), "SELECT * FROM stage_output")
            self.assertTrue(res["fix_summary"])
            self.assertTrue(res["validation"]["passed"] and res["root_cause_resolved"])
        self.assertGreaterEqual(seen, 5)
        self.assertTrue(role_agents.FIX_MEMORY and all(m["validated_sql"] for m in role_agents.FIX_MEMORY))

    def test_when_no_candidate_passes_the_agent_loop_still_runs_and_sees_why(self):
        shown = []

        class Bad(MockPolicy):
            async def chat(self, client, system, user, preferred="groq"):
                if "panel of three" not in system.lower() and "repairing" in system.lower():
                    shown.append(user)
                return await super().chat(client, system, user, preferred)

        res = run(run_scripted(Bad(2, "wrong_fix").chat, 2))
        self.assertNotEqual(res["recovery_label"], "AGENT_FIXED")
        self.assertTrue(any("rejected_because" in s for s in shown))   # the agent was told what the tested candidates did wrong

    def test_provider_down_skips_the_council_and_falls_back_honestly(self):
        res = run(run_scripted(MockPolicy(1, "down").chat, 1))
        self.assertEqual(res["recovery_label"], "SAFETY_FALLBACK")


if __name__ == "__main__":
    unittest.main()
