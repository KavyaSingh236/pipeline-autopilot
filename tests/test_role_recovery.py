import asyncio
import json
import unittest
import _helpers  # noqa: F401
import role_agents
from agent_loops import LLM, propose_fault
from eval_core import run_scripted, run_full
from mock_policy import MockPolicy
from pipeline_env import PipelineEnv
from sample_batch import make_batch

run = asyncio.run


class Recorder:
    """Wraps a policy and keeps every payload the agents were shown."""
    def __init__(self, policy): self.p, self.seen = policy, []
    async def chat(self, client, system, user, preferred="groq"):
        self.seen.append(user)
        return await self.p.chat(client, system, user, preferred)


class RoleRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.patch = _helpers.fast_dbt(); self.patch.start()
    def tearDown(self): self.patch.stop()

    def test_good_agents_fix_with_stage_level_tools(self):
        from sample_faults import SOURCE_FAULTS
        by_sql = {f['sql']: f for f in SOURCE_FAULTS}
        seen = set()
        for seed in range(12):
            with self.subTest(seed=seed):
                res = run(run_scripted(MockPolicy(seed, 'good').chat, seed))
                f = by_sql[res['ground_truth']['params']['sql']]
                seen.add(f['title'])
                if f['fix'] is None:   # information destroyed: cleaning cannot repair it, the labelled fallback must take over
                    self.assertEqual(res['recovery_label'], 'SAFETY_FALLBACK', f['title'])
                    continue
                self.assertEqual(res['recovery_label'], 'AGENT_FIXED', (f['title'], res.get('scoring')))
                self.assertTrue(res['root_cause_resolved'])
                self.assertTrue(res['validation']['passed'])
                self.assertTrue(res['fix_summary'])
                patches = [t for t in res['tool_trace'] if t['mutating'] and t['ok']]
                self.assertTrue(patches)
                self.assertNotEqual(patches[-1]['args']['sql'].strip(), 'SELECT * FROM stage_output')   # real cleaning logic, not a pass-through
                self.assertLessEqual(sum(1 for t in res['tool_trace'] if t.get('agent') == 'recovery' and not t.get('cached')), 7)
        self.assertGreaterEqual(len(seen), 5)

    def test_ground_truth_is_never_shown_to_agents(self):
        rec = Recorder(MockPolicy(2, 'good'))
        res = run(run_scripted(rec.chat, 2))
        mech = res['ground_truth']['params']['sql']
        agent_payloads = [s for s in rec.seen if '"tool_results"' in s or '"history"' in s or '"context"' in s or True]
        self.assertTrue(agent_payloads)
        for s in agent_payloads:
            self.assertNotIn('ground_truth', s)
            self.assertNotIn(mech, s)

    def test_provider_down_uses_labelled_safety_fallback(self):
        res = run(run_scripted(MockPolicy(1, 'down').chat, 1))
        self.assertEqual(res['recovery_label'], 'SAFETY_FALLBACK')
        self.assertNotEqual(res['recovery_label'], 'AGENT_FIXED')

    def test_wrong_fix_is_never_counted_as_an_agent_fix(self):
        res = run(run_scripted(MockPolicy(3, 'wrong_fix').chat, 3))
        self.assertNotEqual(res['recovery_label'], 'AGENT_FIXED')
        self.assertIn(res['recovery_label'], {'SAFETY_FALLBACK', 'UNVERIFIED'})

    def test_agent_that_never_submits_is_not_a_fix(self):
        res = run(run_scripted(MockPolicy(4, 'no_submit').chat, 4))
        self.assertNotEqual(res['recovery_label'], 'AGENT_FIXED')

    def test_llm_budget_is_enforced(self):
        llm = LLM(None, budget=3, chat=MockPolicy(5, 'good').chat)
        from eval_core import scripted_incident
        env, chaos = scripted_incident(5)
        res = run(role_agents.respond(env, chaos, llm))
        self.assertLessEqual(llm.calls, 3)
        self.assertNotEqual(res['recovery_label'], 'AGENT_FIXED') if llm.last_error else None

    def test_full_experiment_chaos_to_recovery(self):
        res = run(run_full(MockPolicy(7, 'good').chat, 7))
        self.assertIn(res['recovery_label'], {'AGENT_FIXED', 'SAFETY_FALLBACK', 'UNVERIFIED'})
        self.assertIn('ground_truth', res)

    def test_chaos_invents_its_own_defect_and_it_really_runs(self):
        rows = make_batch(1)
        async def go(plan):
            async def chat(c, s, u, preferred='groq'):
                return plan, 'm'
            return await propose_fault(LLM(None, 4, chat), rows, {}, [], [])
        env, chaos = run(go({'title': 'x', 'scenario': 's', 'stage': 'extract', 'table': None, 'sql': 'SELECT * FROM stage_output WHERE rank <= 3'}))
        self.assertTrue(env.fault_active())
        self.assertEqual(chaos['executed']['stage'], 'extract')
        self.assertIn('rank', chaos['executed']['params']['sql'])

    def test_chaos_prompt_has_no_fault_catalogue(self):
        seen = []
        async def chat(c, s, u, preferred='groq'):
            seen.append((s, u))
            return {'title': 't', 'scenario': 's', 'stage': 'extract', 'sql': 'SELECT * FROM stage_output WHERE rank <= 3'}, 'm'
        run(propose_fault(LLM(None, 4, chat), make_batch(1), {}, [], []))
        text = (seen[0][0] + seen[0][1]).lower()
        for word in ('primitives', 'truncate_extraction', 'drop_page', 'schema_drift', 'mechanism'):
            self.assertNotIn(word, text)
        self.assertIn('dataset', text)

    def test_chaos_rejections(self):
        rows = make_batch(1)
        async def bad(plan):
            async def chat(c, s, u, preferred='groq'):
                return plan, 'm'
            return await propose_fault(LLM(None, 4, chat), rows, {}, [], [])
        base = {'title': 't', 'scenario': 's', 'stage': 'extract', 'table': None}
        for sql in ('DROP TABLE stage_output', 'SELECT nope FROM stage_output', 'SELECT * FROM stage_output'):   # invalid, crashing, no effect
            with self.subTest(sql=sql), self.assertRaises(ValueError):
                run(bad(dict(base, sql=sql)))
        for stage in ('nowhere', 'bronze', 'silver', 'gold'):   # chaos may only damage the incoming source data
            with self.subTest(stage=stage), self.assertRaises(ValueError):
                run(bad(dict(base, stage=stage, sql='SELECT * REPLACE (rank + 1 AS rank) FROM stage_output')))

    def test_chaos_unavailable_raises(self):
        with self.assertRaises(ValueError):
            run(propose_fault(LLM(None, 2, MockPolicy(0, 'down').chat), make_batch(1), {}, [], []))


if __name__ == '__main__':
    unittest.main()
