import sys, unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'backend'))
from recovery_evidence import reconcile
class EvidenceTests(unittest.TestCase):
    def test_duplicate_and_missing(self):
        a={'id':'a','rank':1}; b={'id':'b','rank':2}
        result=reconcile([a,b],[a,a])
        self.assertEqual(result['missing_source_records'],[b])
        self.assertEqual(result['unexpected_records'],[{'index':1,'row':a}])
    def test_type_and_missing_field(self):
        result=reconcile([{'id':'a','rank':1,'score':None}],[{'id':'a','rank':True}])
        fields=result['same_id_field_differences'][0]['fields']
        self.assertIn('rank',fields)
        self.assertFalse(fields['score']['actual_present'])
    def test_clean(self):
        self.assertFalse(any(reconcile([{'id':'a'}],[{'id':'a'}]).values()))
