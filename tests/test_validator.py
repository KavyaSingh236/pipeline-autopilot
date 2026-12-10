import unittest
import _helpers  # noqa: F401
import dbt_runner
import validator
from pipeline_env import PipelineEnv
from sample_batch import make_batch

SRC = make_batch(1)


class ValidatorTests(unittest.TestCase):
    def test_clean_pipeline_passes(self):
        env = PipelineEnv(SRC)
        v = validator.validate(env)
        self.assertTrue(v['passed'], v['findings'])
        self.assertEqual(sorted(v['engines']), ['duckdb', 'pandera'])

    def test_verdict_ignores_agent_claims(self):
        env = PipelineEnv(SRC)
        env.inject_sql('bronze', "SELECT * REPLACE (CASE WHEN _page = 2 THEN rank + 40 ELSE rank END AS rank) FROM stage_output")
        env.last_validation = {'passed': True, 'findings': []}   # a forged "all good"
        env.tech_used.add('i-fixed-it')
        self.assertFalse(validator.validate(env)['passed'])

    def test_pandera_contract_flags_padded_text_and_bad_types(self):
        env = PipelineEnv(SRC)
        env.inject_sql('bronze', "SELECT * REPLACE (CASE WHEN _page = 1 THEN '  ' || term || ' ' ELSE term END AS term) FROM stage_output")
        checks = {f['check'] for f in validator.validate(env)['findings']}
        self.assertIn('values_match_source:term', checks)
        env2 = PipelineEnv(SRC)
        env2.inject_sql('bronze', "SELECT * REPLACE (CASE WHEN _page = 1 THEN rank + 40 ELSE rank END AS rank) FROM stage_output")
        self.assertTrue(any(f['check'].startswith('pandera:') for f in validator.validate(env2)['findings']))

    def test_reconciliation_catches_a_silently_wrong_gold(self):
        env = PipelineEnv(SRC)
        env.inject_sql('gold', 'SELECT * REPLACE (best_rank + 1 AS best_rank) FROM stage_output', 'gold_terms')
        v = validator.validate(env)
        self.assertEqual({f['layer'] for f in v['findings']}, {'gold'})

    def test_summary_hides_row_level_answers(self):
        env = PipelineEnv(SRC)
        env.inject_sql('bronze', 'SELECT * FROM stage_output WHERE _page <> 2')
        s = validator.summary(validator.validate(env))
        self.assertFalse(s['passed'])
        self.assertTrue(all(set(f) == {'layer', 'check', 'detail'} for f in s['failed_checks']))


@unittest.skipUnless(dbt_runner.available(), 'dbt-core / dbt-duckdb not installed')
class RealDbtGateTests(unittest.TestCase):
    def test_dbt_project_runs_and_gates(self):
        env = PipelineEnv(SRC)
        ok = validator.validate(env, full=True)
        self.assertTrue(ok['passed'], ok['findings'])
        self.assertTrue(ok['dbt']['available'] and ok['dbt']['passed'])
        self.assertIn('dbt', env.tech_used)
        bad = PipelineEnv(SRC)
        bad.inject_sql('bronze', 'SELECT * FROM stage_output UNION ALL SELECT * FROM stage_output WHERE _page = 2')
        v = validator.validate(bad, full=True)
        self.assertFalse(v['dbt']['passed'])
        self.assertTrue(any(f['check'].startswith('dbt:') for f in v['findings']))


if __name__ == '__main__':
    unittest.main()


class EmptyLeadersTests(unittest.TestCase):
    def test_no_rank_one_in_batch_is_not_a_failure(self):
        rows = [{"id": f"x{i}", "refresh_date": "2026-01-01", "region": "A", "region_id": "1", "term": f"t{i}",
                 "week": "2026-01-01", "rank": 2 + i % 5, "score": 10.0} for i in range(30)]
        env = PipelineEnv(rows)
        self.assertEqual(env.layers["gold_leaders"], [])
        res = validator.validate(env, False)
        self.assertTrue(res["passed"], res["findings"])
