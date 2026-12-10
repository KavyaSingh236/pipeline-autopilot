import unittest
import _helpers  # noqa: F401
from pipeline_env import PipelineEnv
from sample_batch import make_batch
from toolkit import Toolkit, check_sql, TOOLS

DROP3 = ('extract', 'SELECT * FROM stage_output WHERE _page <> 3', None)
NOOP = 'SELECT * FROM stage_output'
SHIFT = ('extract', 'SELECT * REPLACE (rank + 1 AS rank) FROM stage_output', None)
UNSHIFT = 'SELECT * REPLACE (rank - 1 AS rank) FROM stage_output'


def kit(fault=None):
    env = PipelineEnv(make_batch(1))
    if fault:
        env.inject_sql(*fault)
    return env, Toolkit(env)


class ToolkitTests(unittest.TestCase):
    def test_arguments_are_validated(self):
        _, tk = kit()
        for name, args in (('get_stage_logs', {'stage': 'nope'}), ('get_stage_logs', {'stage': 'extract', 'n': 9999}), ('get_run_state', {'unexpected': 1}),
                           ('duckdb_patch', {'stage': 'nope', 'sql': NOOP}), ('duckdb_patch', {'stage': 'silver', 'sql': 'x'}), ('rerun_stage', {'stage': 'everything'}),
                           ('pandera_check', {'layer': 'nope'})):
            with self.subTest(name=name, args=args):
                self.assertIn('error', tk.call('recovery', name, args))
        self.assertFalse(any(t['ok'] for t in tk.trace))

    def test_roles_are_enforced(self):
        _, tk = kit()
        for name, args in (('duckdb_patch', {'stage': 'silver', 'sql': NOOP}), ('rerun_stage', {'stage': 'silver'}),
                           ('repair_edits', {'layer': 'bronze', 'edits': [{'op': 'delete_row', 'index': 0}]})):
            self.assertIn('error', tk.call('detective', name, args))
        self.assertIn('error', tk.call('recovery', 'submit_diagnosis', {}))
        self.assertIn('error', tk.call('detective', 'no_such_tool', {}))
        self.assertFalse(any(TOOLS[s['tool']].mutating for s in tk.specs('detective')))

    def test_no_fix_is_named_after_a_fault(self):
        names = set(TOOLS)
        self.assertFalse(names & {'refetch_pages', 'rebuild_stage', 'rerun_transform', 'reconcile_records'})
        self.assertTrue({'duckdb_query', 'polars_profile', 'pandera_check', 'run_dbt_test', 'duckdb_patch'} <= names)

    def test_sql_is_read_only(self):
        _, tk = kit()
        ok = tk.call('detective', 'duckdb_query', {'query': 'select page, count(*) n from bronze group by page order by page'})
        self.assertEqual(ok['returned'], 10)
        for bad in ('drop table bronze', 'select 1; select 2', 'select * from bronze -- x', "copy bronze to 'x.csv'", 'pragma database_list',
                    "select * from read_csv('/etc/passwd')", 'update silver set rank=1', "attach 'x.db' as x", 'with a as (select 1) insert into silver select * from a'):
            with self.subTest(bad=bad):
                self.assertIn('error', tk.call('detective', 'duckdb_query', {'query': bad}))
        with self.assertRaises(ValueError):
            check_sql('delete from silver')

    def test_patch_sql_goes_through_the_same_guard(self):
        env, tk = kit(('silver', 'SELECT * FROM stage_output WHERE rank <= 3', None))
        for bad in ("DROP TABLE stage_output", "SELECT * FROM read_csv('x')", 'SELECT 1; SELECT 2'):
            self.assertIn('error', tk.call('recovery', 'duckdb_patch', {'stage': 'silver', 'sql': bad}))
        self.assertTrue(env.fault_active())

    def test_table_argument_is_ignored_outside_gold(self):
        _, tk = kit(SHIFT)
        r = tk.call('recovery', 'duckdb_patch', {'stage': 'extract', 'table': 'extract', 'sql': UNSHIFT})
        self.assertTrue(r['validator']['passed'])
        self.assertIn('error', tk.call('recovery', 'duckdb_patch', {'stage': 'gold', 'table': 'silver', 'sql': NOOP}))

    def test_sql_row_limit(self):
        _, tk = kit()
        self.assertEqual(tk.call('detective', 'duckdb_query', {'query': 'select * from source_snapshot'})['returned'], 40)

    def test_read_only_calls_do_not_change_state_and_are_cached(self):
        env, tk = kit(DROP3)
        v = env.version
        a = tk.call('detective', 'compare_to_source', {'layer': 'bronze'})
        b = tk.call('detective', 'compare_to_source', {'layer': 'bronze'})
        self.assertEqual(a, b)
        self.assertTrue(tk.trace[-1].get('cached'))
        self.assertEqual(env.version, v)
        self.assertEqual([int(k) for k in a['missing_by_source_page']], [3])

    def test_pandera_and_polars_tools(self):
        _, tk = kit(('bronze', "SELECT * REPLACE (CASE WHEN _page = 1 THEN rank + 40 ELSE rank END AS rank) FROM stage_output", None))
        self.assertFalse(tk.call('detective', 'pandera_check', {'layer': 'bronze'})['passed'])
        prof = tk.call('detective', 'polars_profile', {'layer': 'bronze', 'columns': ['rank']})
        self.assertGreater(prof['columns']['rank']['max'], 25)

    def test_mutating_tools_report_the_validator_verdict_and_are_traced(self):
        env, tk = kit(SHIFT)
        r = tk.call('recovery', 'duckdb_patch', {'stage': 'extract', 'sql': UNSHIFT})
        self.assertTrue(r['validator']['passed'])
        self.assertTrue(r['next_batch_dry_run']['would_pass'])
        self.assertTrue(env.fault_active())   # the defect stays deployed: the repair corrects its output
        last = tk.trace[-1]
        self.assertTrue(last['mutating'] and last['ok'] and last['validator_passed'])
        self.assertEqual(env.mutations[-1]['tool'], 't_patch_stage')

    def test_an_identity_patch_corrects_nothing(self):
        _, tk = kit(SHIFT)
        r = tk.call('recovery', 'duckdb_patch', {'stage': 'extract', 'sql': NOOP})
        self.assertFalse(r['validator']['passed'])

    def test_a_wrong_stage_patch_does_not_pass(self):
        env, tk = kit(('silver', 'SELECT * FROM stage_output WHERE rank <= 3', None))
        r = tk.call('recovery', 'duckdb_patch', {'stage': 'bronze', 'sql': NOOP})
        self.assertFalse(r['validator']['passed'])
        self.assertNotIn('next_batch_dry_run', r)

    def test_repair_edits_cannot_touch_provenance_or_exceed_limits(self):
        _, tk = kit()
        self.assertIn('error', tk.call('recovery', 'repair_edits', {'layer': 'bronze', 'edits': [{'op': 'set', 'index': 0, 'field': '_page', 'value': 9}]}))
        self.assertIn('error', tk.call('recovery', 'repair_edits', {'layer': 'bronze', 'edits': [{'op': 'delete_row', 'index': 99999}]}))
        self.assertIn('error', tk.call('recovery', 'repair_edits', {'layer': 'gold_terms', 'edits': [{'op': 'delete_row', 'index': 0}]}))

    def test_stage_logs_return_the_latest_run(self):
        env, tk = kit(DROP3)
        logs = tk.call('detective', 'get_stage_logs', {'stage': 'extract', 'n': 40})
        self.assertTrue(all(l.startswith(f"[run {logs['run']}]") for l in logs['lines']))
        self.assertTrue(any('post_step' in l and 'rows_out=225' in l for l in logs['lines']))


if __name__ == '__main__':
    unittest.main()
