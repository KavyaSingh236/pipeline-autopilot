import unittest
from unittest.mock import AsyncMock, MagicMock
from test_data_quality import BASE
import data_source as ds

class DemoETLTests(unittest.IsolatedAsyncioTestCase):
    async def test_isolated_sql(self):
        conn = MagicMock()
        conn.transaction.return_value.__aenter__ = AsyncMock()
        conn.transaction.return_value.__aexit__ = AsyncMock(return_value=False)
        conn.execute = AsyncMock()
        conn.executemany = AsyncMock()
        conn.fetchval = AsyncMock(side_effect=[100,0,25,25,0,0,100,100,25,1])
        counts = await ds.run_demo_etl(conn, BASE,100)
        self.assertEqual(counts['bronze.raw_trends'],100)
        for call in conn.execute.call_args_list:
            sql=call.args[0]
            if not sql.startswith('CREATE TEMP TABLE'):
                self.assertNotIn('bronze.raw_trends',sql)
                self.assertNotIn('silver.trends_clean',sql)
                self.assertNotIn('gold.',sql)
        self.assertIn('pg_temp.pa_demo_raw',conn.executemany.call_args.args[0])
    async def test_invalid_input_never_writes(self):
        conn=MagicMock()
        with self.assertRaises(ValueError):
            await ds.run_demo_etl(conn,[],100)
        conn.transaction.assert_not_called()
