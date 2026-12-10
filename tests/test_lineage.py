import unittest
from lineage import lineage
class LineageTests(unittest.TestCase):
    def test_bundled_models(self):
        models=lineage()['models']
        self.assertIn('silver_trends',models)
        self.assertIn('silver_trends',str(models['gold_terms']))
