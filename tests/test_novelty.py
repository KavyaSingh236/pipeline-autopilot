import unittest
from novelty import similar
class NoveltyTests(unittest.TestCase):
    def test_overlap_ignores_count_and_type(self):
        a=[('set','rank','int'),('set','score','str')]
        self.assertTrue(similar(a, [[('set','rank','str'),('set','score','float'),('set','score','float')]]))
        self.assertFalse(similar(a, [[('delete_field','week','NoneType')]]))
