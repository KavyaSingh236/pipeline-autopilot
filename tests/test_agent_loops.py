import asyncio
import unittest
import _helpers  # noqa: F401
from agent_loops import Agent, LLM, DETECTIVE_SYSTEM
from pipeline_env import PipelineEnv
from sample_batch import make_batch
from toolkit import Toolkit

run = asyncio.run


def scripted(replies):
    it = iter(replies)
    async def chat(c, s, u, preferred='groq'):
        try: return next(it), 'm'
        except StopIteration: return None, None
    return chat


def agent(replies, **kw):
    env = PipelineEnv(make_batch(1)); env.inject_sql('extract', 'SELECT * FROM stage_output WHERE _page <> 2')
    llm = LLM(None, kw.pop('budget', 14), scripted(replies))
    return Agent('detective', DETECTIVE_SYSTEM, llm, Toolkit(env), {}, **kw), llm


SUBMIT = {'tool_calls': [{'tool': 'submit_diagnosis', 'args': {'affected_stage': 'extract', 'root_cause': 'a page is missing from extraction', 'evidence': ['e'], 'confidence': .5}}]}
CALL = {'tool_calls': [{'tool': 'get_run_state', 'args': {}}]}


class LoopTests(unittest.TestCase):
    def test_langgraph_engine_runs_and_submits(self):
        a, _ = agent([CALL, SUBMIT])
        out = run(a.run())
        self.assertEqual(out['engine'], 'langgraph')
        self.assertEqual(out['stop_reason'], 'submitted')
        self.assertIsNotNone(out['outcome'])

    def test_tool_call_cap_still_allows_final_submit(self):
        a, _ = agent([CALL, CALL, SUBMIT], max_tool_calls=2)
        out = run(a.run())
        self.assertLessEqual(out['tool_calls'], 2 + 1)
        self.assertIsNotNone(out['outcome'])

    def test_unavailable_llm_yields_no_outcome(self):
        a, _ = agent([])
        out = run(a.run())
        self.assertIsNone(out['outcome'])
        self.assertEqual(out['llm_failures'], 3)

    def test_budget_exhaustion(self):
        a, llm = agent([CALL] * 10, budget=2)
        out = run(a.run())
        self.assertLessEqual(llm.calls, 2)
        self.assertIsNone(out['outcome'])

    def test_recovery_cannot_submit_before_changing_anything(self):
        from agent_loops import RECOVERY_SYSTEM
        env = PipelineEnv(make_batch(1)); env.inject_sql('silver', 'SELECT * FROM stage_output WHERE rank <= 3')
        sub = {'tool_calls': [{'tool': 'submit_recovery', 'args': {'summary': 'all good'}}]}
        a = Agent('recovery', RECOVERY_SYSTEM, LLM(None, 14, scripted([sub, sub, sub, sub])), Toolkit(env), {}, max_steps=4)
        out = run(a.run())
        self.assertIsNone(out['outcome'])
        self.assertTrue(any('nothing has been changed' in str(c) for s in out['steps'] for c in s['calls']))
        patch = {'tool_calls': [{'tool': 'duckdb_patch', 'args': {'stage': 'silver', 'sql': 'SELECT * FROM stage_output'}}]}
        a = Agent('recovery', RECOVERY_SYSTEM, LLM(None, 14, scripted([patch, sub])), Toolkit(env), {}, max_steps=4)
        self.assertIsNotNone(run(a.run())['outcome'])


if __name__ == '__main__':
    unittest.main()
