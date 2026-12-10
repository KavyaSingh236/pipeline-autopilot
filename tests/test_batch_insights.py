import asyncio
import unittest
import _helpers  # noqa: F401
import batch_insights as bi
from sample_batch import make_batch

Q = [{'title': 'Top terms', 'scope': 'current', 'sql': 'SELECT term, count(DISTINCT region) AS regions FROM silver GROUP BY term ORDER BY regions DESC, term LIMIT 3'},
     {'title': 'Weeks', 'scope': 'historical', 'sql': 'SELECT week, count(*) AS records FROM silver GROUP BY week ORDER BY week'}]


class InsightTests(unittest.TestCase):
    def test_no_catalogue_exists(self):
        self.assertFalse(hasattr(bi, 'TOOLS'))

    def test_ai_written_queries_run_and_are_narrated(self):
        res = bi.analyze(make_batch(1), Q)
        self.assertEqual(len(res), 2)
        out = bi.narrate(res)
        self.assertEqual({o['scope'] for o in out}, {'current batch', 'historical weeks'})
        self.assertTrue(all(o['text'].strip() for o in out))

    def test_custom_sql_must_be_read_only(self):
        for bad in ('drop table silver', 'select 1; select 2', "select * from read_csv('x')", 'delete from silver', 'select * from silver -- x'):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                bi.check_custom_sql(bad)

    def test_bad_query_is_recorded_not_raised(self):
        res = bi.analyze(make_batch(1), [{'title': 'bad', 'sql': 'SELECT nope FROM silver'}, {'title': 'drop', 'sql': 'DROP TABLE silver'}])
        self.assertTrue(all('error' in v for v in res.values()))
        self.assertIn('failed', bi.narrate(res)[0]['text'])

    def test_plan_is_cleaned(self):
        plan = {'queries': [{'title': 'a', 'scope': 'weird', 'sql': 'SELECT 1'}, {'title': 'x'}, 'junk'] + [{'sql': 'SELECT 2'}] * 9}
        out = bi.clean_plan(plan)
        self.assertEqual(len(out), 5 if len(out) > 5 else len(out))
        self.assertLessEqual(len(out), bi.MAX_QUERIES)
        self.assertEqual(out[0]['scope'], 'current')
        self.assertEqual(bi.clean_plan(None), [])

    def test_explain_drops_ungrounded_numbers_and_falls_back(self):
        res = bi.analyze(make_batch(1), Q)
        first_regions = res['1. Top terms']['rows'][0]['regions']

        async def good(client, system, user, preferred='gemini'):
            return {'insights': [{'scope': 'current', 'text': f'A term appears in {first_regions} regions.'}, {'scope': 'current', 'text': 'Exactly 98765 things happened.'}]}, 'm'

        async def down(client, system, user, preferred='gemini'):
            return None, None
        out = asyncio.run(bi.explain(good, None, res))
        self.assertEqual(len(out), 1)
        self.assertIn(str(first_regions), out[0]['text'])
        fallback = asyncio.run(bi.explain(down, None, res))
        self.assertEqual(fallback, bi.narrate(res))


if __name__ == '__main__':
    unittest.main()
