"""Hand-written defects used ONLY by the mock policy, tests and the offline benchmark/optimizer.

The live Chaos agent never sees this file: it invents its own defect from the dataset profile (see agent_loops.CHAOS_SYSTEM).
Each entry is a SQL step over `stage_output`. Source defects (stage "extract") are the ones the mock Chaos agent may inject;
`fix` is the corrective SQL the scripted mock recovery agent applies (None = information was destroyed and cannot be repaired).
"""
SAMPLE_FAULTS = [
    {"title": "Page 3 silently dropped", "stage": "extract", "table": None, "sql": "SELECT * FROM stage_output WHERE _page <> 3", "fix": None,
     "scenario": "Row totals are lower than the upstream count; no errors were raised."},
    {"title": "Score column renamed upstream", "stage": "extract", "table": None, "sql": "SELECT * EXCLUDE (score), score AS score_value FROM stage_output",
     "fix": "SELECT * EXCLUDE (score_value), score_value AS score FROM stage_output", "scenario": "Scores are NULL for every row downstream."},
    {"title": "Rank offset on some pages", "stage": "extract", "table": None,
     "sql": "SELECT * REPLACE (CASE WHEN _page % 3 = 0 THEN rank + 30 ELSE rank END AS rank) FROM stage_output",
     "fix": "SELECT * REPLACE (CASE WHEN _page % 3 = 0 THEN rank - 30 ELSE rank END AS rank) FROM stage_output",
     "scenario": "A group of rows fails the rank contract."},
    {"title": "Duplicate load of page 2", "stage": "extract", "table": None,
     "sql": "SELECT * FROM stage_output UNION ALL SELECT * FROM stage_output WHERE _page = 2", "fix": "SELECT DISTINCT * FROM stage_output",
     "scenario": "Row counts exceed the source and ids repeat."},
    {"title": "Padded terms on page 1", "stage": "extract", "table": None,
     "sql": "SELECT * REPLACE (CASE WHEN _page = 1 THEN '  ' || term || ' ' ELSE term END AS term) FROM stage_output",
     "fix": "SELECT * REPLACE (trim(term) AS term) FROM stage_output", "scenario": "Term values on one page carry stray spaces."},
    {"title": "Region ids zero-padded", "stage": "extract", "table": None,
     "sql": "SELECT * REPLACE (lpad(region_id, 5, '0') AS region_id) FROM stage_output",
     "fix": "SELECT * REPLACE (ltrim(region_id, '0') AS region_id) FROM stage_output", "scenario": "Region ids have leading zeros and no longer join to reference data."},
    {"title": "Ranks shifted by one", "stage": "extract", "table": None, "sql": "SELECT * REPLACE (rank + 1 AS rank) FROM stage_output",
     "fix": "SELECT * REPLACE (rank - 1 AS rank) FROM stage_output", "scenario": "Ranks start at 2 and the worst rank is 26."},
    {"title": "Scores scaled by 100", "stage": "extract", "table": None, "sql": "SELECT * REPLACE (score * 100 AS score) FROM stage_output",
     "fix": "SELECT * REPLACE (score / 100 AS score) FROM stage_output", "scenario": "Scores look two orders of magnitude too large."},
    {"title": "Week dates reformatted", "stage": "extract", "table": None, "sql": "SELECT * REPLACE (replace(week, '-', '/') AS week) FROM stage_output",
     "fix": "SELECT * REPLACE (replace(week, '/', '-') AS week) FROM stage_output", "scenario": "Week values use slashes instead of ISO dashes."},
    # downstream samples: used only to test the environment itself (the live Chaos agent cannot target these stages)
    {"title": "Terms upper-cased in silver", "stage": "silver", "table": None, "sql": "SELECT * REPLACE (upper(term) AS term) FROM stage_output",
     "fix": "SELECT * REPLACE (lower(term) AS term) FROM stage_output", "scenario": "Silver terms no longer match the normalized form."},
    {"title": "Regions off by one in gold terms", "stage": "gold", "table": "gold_terms", "sql": "SELECT * REPLACE (regions + 1 AS regions) FROM stage_output",
     "fix": "SELECT * REPLACE (regions - 1 AS regions) FROM stage_output", "scenario": "Term coverage numbers in gold are higher than expected."},
]
SOURCE_FAULTS = [f for f in SAMPLE_FAULTS if f["stage"] == "extract"]
