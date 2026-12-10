import unittest
import _helpers  # noqa: F401
import validator
from pipeline_env import PipelineEnv
from sample_batch import make_batch
from sample_faults import SAMPLE_FAULTS

SRC = make_batch(1)


class SqlFaultTests(unittest.TestCase):
    def test_clean_pipeline_passes(self):
        self.assertTrue(validator.validate(PipelineEnv(SRC))['passed'])

    def test_every_sample_defect_executes_and_is_detected(self):
        for f in SAMPLE_FAULTS:
            with self.subTest(f['title']):
                env = PipelineEnv(SRC)
                truth = env.inject_sql(f['stage'], f['sql'], f['table'])
                self.assertEqual(truth['stage'], f['stage'])
                self.assertTrue(env.fault_active())
                self.assertTrue(truth['params']['columns_changed'] or truth['params']['rows_before'] != truth['params']['rows_after'])
                self.assertFalse(validator.validate(env)['passed'], f"{f['title']} left the pipeline healthy")

    def test_fault_changes_the_stage_not_a_sample(self):
        env = PipelineEnv(SRC)
        env.inject_sql('extract', 'SELECT * FROM stage_output WHERE _page <> 3', None)
        self.assertEqual({r['_page'] for r in env.layers['raw']}, set(range(1, 11)) - {3})
        self.assertIn('post_step[extract]: rows_in=250 rows_out=225', '\n'.join(env.logs['extract']))
        self.assertEqual(len(env.layers['bronze']), 225)

    def test_repair_corrects_the_damaged_output_and_the_defect_stays_deployed(self):
        env = PipelineEnv(SRC)
        env.inject_sql('silver', 'SELECT * REPLACE (upper(term) AS term) FROM stage_output', None)
        env.patch_stage('bronze', 'SELECT * FROM stage_output')           # wrong stage: not fixed
        self.assertFalse(validator.validate(env)['passed'])
        env.patch_stage('silver', 'SELECT * FROM stage_output')           # identity: corrects nothing
        self.assertFalse(validator.validate(env)['passed'])
        env.patch_stage('silver', 'SELECT * REPLACE (lower(term) AS term) FROM stage_output')
        self.assertTrue(validator.validate(env)['passed'])
        self.assertTrue(env.fault_active())
        self.assertIn('repair_step[silver]', '\n'.join(env.logs['silver']))
        self.assertTrue(env.fresh_run_passes(validator.validate))

    def test_information_destroying_defects_cannot_be_repaired_by_cleaning(self):
        env = PipelineEnv(SRC)
        env.inject_sql('extract', 'SELECT * FROM stage_output WHERE _page <> 3', None)
        env.patch_stage('extract', 'SELECT * FROM stage_output')
        self.assertFalse(validator.validate(env)['passed'])

    def test_every_source_defect_has_a_working_cleaning_repair(self):
        from sample_faults import SOURCE_FAULTS
        for f in SOURCE_FAULTS:
            with self.subTest(f['title']):
                env = PipelineEnv(SRC)
                env.inject_sql(f['stage'], f['sql'], f['table'])
                if f['fix'] is None:
                    continue
                env.patch_stage(f['stage'], f['fix'])
                v = validator.validate(env)
                self.assertTrue(v['passed'], v['findings'])
                self.assertTrue(env.fresh_run_passes(validator.validate))

    def test_rerun_does_not_remove_a_deployed_defect(self):
        env = PipelineEnv(SRC)
        env.inject_sql('silver', 'SELECT * REPLACE (upper(term) AS term) FROM stage_output', None)
        env.rerun_stage('silver')
        self.assertFalse(validator.validate(env)['passed'])

    def test_today_only_repair_is_caught_by_the_dry_run(self):
        env = PipelineEnv(SRC)
        env.inject_sql('extract', 'SELECT * FROM stage_output WHERE NOT (_page = 3 AND rank = 1)', None)
        lost = [r for r in SRC[50:75] if r['rank'] == 1]
        env.repair_edits('bronze', [{'op': 'append', 'row': dict(r)} for r in lost])
        self.assertTrue(validator.validate(env)['passed'])
        self.assertFalse(env.fresh_run_passes(validator.validate))

    def test_safety_fallback_restores_the_checkpoint(self):
        env = PipelineEnv(SRC)
        env.inject_sql('bronze', 'SELECT * FROM stage_output UNION ALL SELECT * FROM stage_output WHERE _page = 2', None)
        env.safety_fallback()
        self.assertTrue(validator.validate(env)['passed'])
        self.assertFalse(env.fault_active())
        self.assertEqual(env.repairs, {})

    def test_bad_steps_are_rejected_and_state_is_restored(self):
        env = PipelineEnv(SRC)
        for stage, sql in (('silver', 'DROP TABLE stage_output'), ('silver', 'SELECT nope FROM stage_output'), ('silver', "SELECT * FROM read_csv('x.csv')"),
                           ('silver', 'SELECT 1 AS a FROM stage_output'), ('nowhere', 'SELECT * FROM stage_output')):
            with self.subTest(sql=sql), self.assertRaises(Exception):
                env.inject_sql(stage, sql, None)
        self.assertIsNone(env.fault)
        self.assertTrue(validator.validate(env)['passed'])
        self.assertEqual(len(SRC), 250)

    def test_one_fault_at_a_time(self):
        env = PipelineEnv(SRC)
        env.inject_sql('silver', 'SELECT * FROM stage_output WHERE rank <= 3', None)
        with self.assertRaises(ValueError):
            env.inject_sql('bronze', 'SELECT * FROM stage_output WHERE _page <> 1', None)

    def test_public_layers_hide_provenance(self):
        for rows in PipelineEnv(SRC).public_layers().values():
            for r in rows:
                self.assertFalse(any(k.startswith('_') for k in r))


if __name__ == '__main__':
    unittest.main()
