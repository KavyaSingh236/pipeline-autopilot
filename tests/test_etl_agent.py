import asyncio
import unittest
import _helpers  # noqa: F401
import etl_agent
from sample_batch import make_batch

SILVER = ("SELECT id, refresh_date, trim(region) AS region, lower(trim(term)) AS term, week, rank, score FROM bronze WHERE rank BETWEEN 1 AND 25")
TERMS = ("SELECT term, count(DISTINCT region)::BIGINT AS regions, round(avg(rank)::DECIMAL(18,6), 2)::DOUBLE AS avg_rank, min(rank)::BIGINT AS best_rank "
         "FROM silver_all GROUP BY term ORDER BY regions DESC, term ASC LIMIT 25")
LEADERS = "SELECT DISTINCT ON (region) region, term, score FROM silver_all WHERE rank = 1 ORDER BY region, term, id"


def scripted(replies):
    it = iter(replies)

    async def chat(client, system, user, preferred="groq"):
        try:
            return next(it), "mock/etl"
        except StopIteration:
            return None, None
    return chat


def call(*calls):
    return {"hypothesis": "step", "calls": [{"tool": t, "args": a} for t, a in calls]}


GOOD = [call(("profile_bronze", {})),
        call(("build_silver", {"sql": SILVER})),
        call(("build_gold", {"terms_sql": TERMS, "leaders_sql": LEADERS})),
        call(("submit_etl", {"summary": "Built silver and gold from bronze.", "decisions": ["trimmed text"], "quality_notes": []}))]


def run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class EtlAgentTests(unittest.TestCase):
    def setUp(self):
        self.rows = make_batch(1)

    def test_agent_builds_validated_silver_and_gold(self):
        res = run(etl_agent.run(scripted(GOOD), self.rows, []))
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["mode"], "agent")
        self.assertEqual(len(res["silver"]), len(etl_agent.reference_silver(self.rows)))
        self.assertTrue(res["gold_terms"])
        self.assertGreaterEqual(res["tool_calls"], 3)

    def test_wrong_sql_fails_the_independent_verdict_and_agent_can_correct_it(self):
        bad = "SELECT id, refresh_date, region, term, week, rank, coalesce(score, 0) AS score FROM bronze WHERE rank BETWEEN 1 AND 25"
        replies = [call(("build_silver", {"sql": bad}))] + GOOD[1:]
        res = run(etl_agent.run(scripted(replies), self.rows, []))
        self.assertTrue(res["ok"])
        first = res["trace"][0]
        self.assertFalse(first["validator_passed"])

    def test_agent_that_never_passes_is_not_used(self):
        bad = "SELECT id, refresh_date, region, term, week, rank, score FROM bronze WHERE rank > 3"
        res = run(etl_agent.run(scripted([call(("build_silver", {"sql": bad}))] * 4), self.rows, []))
        self.assertFalse(res["ok"])

    def test_provider_down_returns_not_ok_without_raising(self):
        res = run(etl_agent.run(scripted([]), self.rows, []))
        self.assertFalse(res["ok"])
        self.assertIn("unavailable", res["reason"])

    def test_validated_sql_is_reused_without_llm_and_reverified(self):
        plan = {"silver_sql": SILVER, "terms_sql": TERMS, "leaders_sql": LEADERS, "summary": "s", "decisions": [], "quality_notes": [], "model": "m"}
        res = run(etl_agent.run(scripted([]), self.rows, [], cache=plan))
        self.assertTrue(res["ok"])
        self.assertEqual((res["mode"], res["llm_calls"]), ("reused", 0))
        broken = dict(plan, silver_sql="SELECT id, refresh_date, region, term, week, rank, score FROM bronze")
        self.assertFalse(run(etl_agent.run(scripted([]), self.rows, [], cache=broken))["ok"])

    def test_sql_is_sandboxed(self):
        sb = etl_agent.EtlSandbox(self.rows, [])
        with self.assertRaises(ValueError):
            sb.query("DROP TABLE bronze")
        with self.assertRaises(ValueError):
            sb.build_silver("SELECT * FROM read_csv('x.csv')")

    def test_history_is_part_of_gold(self):
        hist = [{"id": "h1", "refresh_date": "2026-01-01", "region": "Old DMA", "term": "old term", "week": "2025-12-28", "rank": 1, "score": 5.0}]
        sb = etl_agent.EtlSandbox(self.rows, hist)
        self.assertTrue(sb.build_silver(SILVER)["validator"]["passed"])
        self.assertTrue(sb.build_gold(TERMS, LEADERS)["validator"]["passed"])
        self.assertIn("old term", {r[0] for r in sb.terms} | {r[1] for r in sb.leaders})


if __name__ == "__main__":
    unittest.main()
