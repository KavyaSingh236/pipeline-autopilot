import unittest, importlib.util, sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'backend'))
from engineering_tools import inspect
from recovery_evidence import reconcile
from edits import apply_edits, edit_signature
from test_data_quality import BASE

@unittest.skipUnless(all(importlib.util.find_spec(x) for x in ('duckdb','polars','pandera')), 'engineering dependencies not installed')
class EngineeringTests(unittest.TestCase):
    def test_profile(self):
        rows=[dict(BASE[0]),dict(BASE[0])]; rows[1]['rank']=999
        result=inspect(rows)
        self.assertEqual(result['rows'],2)
        self.assertTrue(result['contract_failures'])
        self.assertTrue(result['duplicate_ids'])

    def test_reconcile_candidates(self):
        result = reconcile([{'id': 'a', 'term': 'x', 'rank': 1}], [{'id': 'b', 'term': 'x', 'rank': 1}])
        self.assertEqual(result['candidate_matches'][0]['missing_record_indices'], [0])

    def test_edits_protect_provenance_and_signature_is_stable(self):
        rows = [{'id': 'a', 'rank': 1, '_page': 1}]
        with self.assertRaises(ValueError):
            apply_edits(rows, [{'op': 'set', 'index': 0, 'field': '_page', 'value': 2}])
        out = apply_edits(rows, [{'op': 'set', 'index': 0, 'field': 'rank', 'value': 2}])
        self.assertEqual(out[0]['rank'], 2)
        self.assertEqual(rows[0]['rank'], 1)
        self.assertEqual(edit_signature([{'op': 'set', 'field': 'rank', 'value': 2}]), edit_signature([{'op': 'set', 'field': 'rank', 'value': 9}]))
