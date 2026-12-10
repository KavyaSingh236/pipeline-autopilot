import asyncio
import unittest
import _helpers  # noqa: F401
import custom_pipeline as cp

COLS = [{"name": n, "type": "x"} for n in ("id", "customer", "amount", "note")]
FIX = ("SELECT id, TRIM(customer) AS customer, CASE WHEN amount > 100 THEN amount/100 ELSE amount END AS amount, note FROM batch")
ETL = {"silver_sql": "SELECT DISTINCT * FROM bronze", "gold_sql": "SELECT COUNT(*) AS orders, ROUND(AVG(amount),2) AS avg_amount FROM silver",
       "summary": "Deduplicated orders and their totals.", "decisions": ["dedupe"]}


def good_rows(n=100):
    return [{"id": str(i), "customer": f"customer {i}", "amount": float(10 + i % 5), "note": "ok"} for i in range(n)]


def damaged():
    rows = good_rows()
    for r in rows[:60]:
        r["customer"] = f"  {r['customer']}  "
    for r in rows[:30]:
        r["amount"] *= 100
    return rows


def scripted(fix=None, etl=None):
    calls = []

    async def ask(system, user):
        calls.append(system[:40])
        if "failed automated data-quality checks" in system:
            return (fix if fix is not None else {"root_cause": "x", "fix_sql": FIX, "explain": "Trimmed names; divided inflated amounts by 100."}), "mock/m"
        return (etl or ETL), "mock/m"
    ask.calls = calls
    return ask


async def no_ai(system, user):
    return None, None


def run(coro):
    return asyncio.run(coro)


class ProfileAndValidateTests(unittest.TestCase):
    def setUp(self):
        self.base = cp.profile(good_rows(), COLS)

    def test_profile_finds_key_and_kinds(self):
        self.assertEqual(self.base["key"], "id")
        self.assertEqual(self.base["columns"]["amount"]["kind"], "number")
        self.assertEqual(self.base["columns"]["customer"]["kind"], "text")

    def test_healthy_batch_has_no_findings_and_each_defect_is_named(self):
        self.assertEqual(cp.validate(good_rows(), cp.profile(good_rows(), COLS), self.base), [])
        types = {f["type"] for f in cp.validate(damaged(), cp.profile(damaged(), COLS), self.base)}
        self.assertEqual(types, {"padded_text", "invalid_range"})
        half = good_rows(30)
        self.assertIn("row_count_anomaly", {f["type"] for f in cp.validate(half, cp.profile(half, COLS), self.base)})
        dup = good_rows() + [dict(good_rows()[0])]
        self.assertIn("duplicate_records", {f["type"] for f in cp.validate(dup, cp.profile(dup, COLS), self.base)})
        nulls = good_rows()
        for r in nulls[:50]:
            r["note"] = None
        self.assertIn("null_threshold_exceeded", {f["type"] for f in cp.validate(nulls, cp.profile(nulls, COLS), self.base)})
        dropped = [{k: v for k, v in r.items() if k != "note"} for r in good_rows()]
        self.assertIn("schema_mismatch", {f["type"] for f in cp.validate(dropped, cp.profile(dropped, [{"name": n} for n in ("id", "customer", "amount")]), self.base)})

    def test_empty_batch_is_a_finding_even_without_a_baseline(self):
        self.assertEqual(cp.validate([], cp.profile([], COLS), None)[0]["type"], "row_count_anomaly")


class ProcessTests(unittest.TestCase):
    def setUp(self):
        self.base = cp.profile(good_rows(), COLS)

    def test_healthy_batch_builds_ai_layers_without_asking_for_a_fix(self):
        ask = scripted()
        res = run(cp.process(ask, good_rows(), COLS, self.base, {}))
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["layers"]["mode"], "agent")
        self.assertEqual(res["layers"]["gold"][0]["orders"], 100)
        self.assertFalse(any("data-quality" in c for c in ask.calls))

    def test_ai_fix_is_applied_only_after_the_same_checks_pass(self):
        res = run(cp.process(scripted(), damaged(), COLS, self.base, {}))
        self.assertEqual(res["status"], "fixed")
        self.assertIn("divided", res["fix"]["explain"])
        self.assertEqual(cp.validate(res["layers"]["silver"], cp.profile(res["layers"]["silver"], COLS), self.base), [])
        self.assertTrue(all(r["amount"] < 100 and r["customer"] == r["customer"].strip() for r in res["layers"]["silver"]))

    def test_a_fix_that_does_not_cure_the_problem_is_rejected_then_held(self):
        weak = {"root_cause": "x", "fix_sql": "SELECT id, TRIM(customer) AS customer, amount, note FROM batch", "explain": "only trims"}
        res = run(cp.process(scripted(fix=weak), damaged(), COLS, self.base, {}))
        self.assertEqual(res["status"], "held")
        self.assertFalse(res["fix"]["ok"])
        self.assertNotIn("layers", res)  # nothing is published

    def test_fix_may_not_drop_columns_add_rows_or_run_unsafe_sql(self):
        for sql in ("SELECT id, customer FROM batch", "SELECT * FROM batch UNION ALL SELECT * FROM batch",
                    "DROP TABLE batch", "SELECT * FROM batch; SELECT 1", "SELECT * FROM read_csv('/etc/passwd')"):
            res = run(cp.process(scripted(fix={"root_cause": "x", "fix_sql": sql, "explain": "e"}), damaged(), COLS, self.base, {}))
            self.assertEqual(res["status"], "held", sql)

    def test_unrecoverable_damage_is_held_and_labelled(self):
        res = run(cp.process(scripted(fix={"root_cause": "rows lost", "fix_sql": None, "explain": "cannot recover"}), good_rows(30), COLS, self.base, {}))
        self.assertEqual(res["status"], "held")
        self.assertIn("not recoverable", res["fix"]["reason"])

    def test_no_ai_means_held_for_defects_and_fixed_sql_for_healthy_batches(self):
        self.assertEqual(run(cp.process(no_ai, damaged(), COLS, self.base, {}))["status"], "held")
        res = run(cp.process(no_ai, good_rows(), COLS, self.base, {}))
        self.assertEqual((res["status"], res["layers"]["mode"]), ("ok", "fallback"))
        self.assertEqual(len(res["layers"]["gold"]), 4)  # one summary row per column

    def test_bad_ai_etl_sql_is_retried_with_the_error_then_falls_back(self):
        bad = {"silver_sql": "SELECT nope FROM bronze", "gold_sql": "SELECT 1 FROM silver"}
        res = run(cp.process(scripted(etl=bad), good_rows(), COLS, self.base, {}))
        self.assertEqual(res["layers"]["mode"], "fallback")

    def test_verified_ai_sql_is_reused_without_another_ai_call(self):
        cache = {}
        run(cp.process(scripted(), good_rows(), COLS, self.base, cache))
        ask = scripted()
        res = run(cp.process(ask, good_rows(), COLS, self.base, cache))
        self.assertEqual(res["layers"]["mode"], "reused")
        self.assertEqual(ask.calls, [])

    def test_first_batch_without_baseline_still_works(self):
        res = run(cp.process(scripted(), good_rows(), COLS, None, {}))
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["new_baseline"]["rows"], 100)


if __name__ == "__main__":
    unittest.main()
