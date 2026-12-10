"""Real data: Google Trends public dataset in BigQuery (bigquery-public-data.google_trends.top_terms).
Top-25 Google Search terms per US region (DMA), refreshed daily by Google."""

from __future__ import annotations

import json
import math
import logging
import os
import random
from datetime import date

logger = logging.getLogger(__name__)

EXPECTED = [
    "id", "refresh_date", "region", "region_id",
    "term", "week", "rank", "score"
]

RANK_MIN, RANK_MAX = 1, 25

# One whitelisted automatic action per error type.
ALLOWED_ACTION = {
    "schema_mismatch": "rename_columns",
    "null_threshold_exceeded": "quarantine_null_rows",
    "data_type_mismatch": "cast_types",
    "duplicate_records": "dedupe_rows",
    "invalid_range": "quarantine_out_of_range",
    "row_count_anomaly": "retry_source_fetch",
}

# Manual choices for critical incidents.
MANUAL_ACTIONS = {
    "reload_last_good_batch": "Reload last known-good batch",
    "accept_partial_batch": "Accept the partial batch as-is",
    "skip_and_keep_previous": "Skip this run, keep previous data",
}

FRACTION_BOUNDS = {
    "null_threshold_exceeded": (0.15, 0.40),
    "data_type_mismatch": (0.02, 0.08),
    "duplicate_records": (0.10, 0.30),
    "invalid_range": (0.05, 0.20),
    "row_count_anomaly": (0.05, 0.30),
    "schema_mismatch": (1.0, 1.0),
}

# Bounded query: do not download the entire dataset. It samples about 50 regions (every 4th DMA) with their top 5 terms for the latest
# refresh/week, so every region contributes a rank-1 term (regional leaders) and the batch holds many different terms.
SQL = """
SELECT
    CAST(refresh_date AS STRING) AS refresh_date,
    CAST(dma_id AS STRING) AS region_id,
    dma_name AS region,
    term,
    CAST(week AS STRING) AS week,
    rank,
    score
FROM `bigquery-public-data.google_trends.top_terms`
WHERE refresh_date >= DATE_SUB(
    CURRENT_DATE(), INTERVAL 7 DAY
)
  AND rank <= 5
  AND MOD(dma_id, 4) = 0
ORDER BY refresh_date DESC, week DESC, dma_id, rank
LIMIT 250
"""


# --------------------------------------------------
# BigQuery extraction
# --------------------------------------------------

def fetch_batch_sync() -> list[dict]:
    """Fetch a bounded real-data batch from BigQuery."""
    from google.cloud import bigquery
    from google.oauth2 import service_account

    info = json.loads(os.environ["GOOGLE_CREDENTIALS_JSON"])

    creds = service_account.Credentials.from_service_account_info(
        info
    )

    client = bigquery.Client(
        project=info["project_id"],
        credentials=creds,
    )

    cfg = bigquery.QueryJobConfig(
        maximum_bytes_billed=2 * 1024**3
    )

    logger.info("Starting BigQuery extraction")

    try:
        query_job = client.query(SQL, job_config=cfg)

        results = query_job.result(
            page_size=250,
            timeout=45,
        )

        raw = [dict(row) for row in results]

        logger.info(
            "BigQuery returned %d rows",
            len(raw)
        )

        if not raw:
            logger.warning("BigQuery returned no rows")
            return []

        latest = max(
            row["refresh_date"] for row in raw
        )

        raw = [
            row for row in raw
            if row["refresh_date"] == latest
        ]

        latest_week = max(
            row["week"] for row in raw
        )

        batch = []

        for r in raw:
            if r["week"] != latest_week:
                continue

            batch.append({
                "id": (
                    f"{r['refresh_date']}|"
                    f"{r['region_id']}|"
                    f"{r['term']}|"
                    f"{r['week']}"
                ),
                "refresh_date": r["refresh_date"],
                "region": r["region"] or "unknown",
                "region_id": r["region_id"],
                "term": r["term"],
                "week": r["week"],
                "rank": int(r["rank"]),
                "score": (
                    None if r["score"] is None
                    else float(r["score"])
                ),
            })

        logger.info(
            "Prepared ETL batch: %d rows",
            len(batch)
        )

        return batch

    except Exception:
        logger.exception("BigQuery extraction failed")
        raise

    finally:
        client.close()


# --------------------------------------------------
# Agent 1: Inject errors into a separate copy
# --------------------------------------------------

def clamp_fraction(error_type: str, f: float) -> float:
    lo, hi = FRACTION_BOUNDS.get(
        error_type, (0.1, 0.3)
    )
    return max(lo, min(hi, f))


def inject(
    error_type: str,
    rows: list[dict],
    rng: random.Random,
    fraction: float | None = None,
) -> list[dict]:

    # Preserve the original clean batch.
    rows = [dict(r) for r in rows]

    n = len(rows)

    if n == 0:
        return rows

    lo, hi = FRACTION_BOUNDS.get(
        error_type, (0.1, 0.3)
    )

    frac = clamp_fraction(
        error_type,
        fraction if fraction is not None
        else (lo + hi) / 2,
    )

    k = min(n, max(1, int(n * frac)))

    if error_type == "schema_mismatch":
        for r in rows:
            r["rank_position"] = r.pop("rank")
            r["gt_schema_v2"] = "v2"

    elif error_type == "null_threshold_exceeded":
        for r in rng.sample(rows, k):
            r["rank"] = None

    elif error_type == "data_type_mismatch":
        for r in rows:
            r["rank"] = str(r["rank"])

        for r in rng.sample(rows, k):
            r["rank"] = "N/A"

    elif error_type == "duplicate_records":
        rows += [
            dict(r) for r in rng.sample(rows, k)
        ]

    elif error_type == "invalid_range":
        for r in rng.sample(rows, k):
            r["rank"] = rng.choice([0, -3, 999])

    elif error_type == "row_count_anomaly":
        rows = rng.sample(rows, k)

    return rows


# --------------------------------------------------
# Validation engine
# --------------------------------------------------

def validate(
    rows: list[dict],
    baseline: int,
) -> list[dict]:

    if not rows:
        return [{
            "type": "row_count_anomaly",
            "detail": "batch is empty",
        }]

    if any(set(r) != set(EXPECTED) for r in rows):
        return [{"type": "schema_mismatch", "detail": "One or more rows have unexpected or missing fields"}]
    for r in rows:
        if any(not isinstance(r[k], str) or not r[k].strip() for k in ("id", "region", "region_id", "term", "refresh_date", "week")):
            return [{"type": "schema_mismatch", "detail": "Required text field missing or invalid"}]
        try:
            date.fromisoformat(r["refresh_date"])
            date.fromisoformat(r["week"])
        except ValueError:
            return [{"type": "schema_mismatch", "detail": "Invalid date"}]
        if r["score"] is not None and (type(r["score"]) not in (int,float) or not math.isfinite(r["score"])):
            return [{"type": "schema_mismatch", "detail": "Invalid score"}]
    n = len(rows)

    strs = sum(
        1 for r in rows
        if r["rank"] is not None and type(r["rank"]) is not int
    )

    if strs:
        return [{
            "type": "data_type_mismatch",
            "detail": (
                f"column 'rank' expected int, "
                f"{strs}/{n} values are strings"
            ),
        }]

    nulls = sum(
        1 for r in rows
        if r["rank"] is None
    )

    if nulls:
        return [{
            "type": "null_threshold_exceeded",
            "detail": (
                f"'rank' null ratio {nulls/n:.0%} "
                f"violates required rank constraint ({nulls}/{n})"
            ),
        }]

    dups = n - len({
        r["id"] for r in rows
    })

    if dups:
        return [{
            "type": "duplicate_records",
            "detail": (
                f"{dups} duplicate primary keys on 'id'"
            ),
        }]

    oor = sum(
        1 for r in rows
        if r["rank"] is not None
        and not (
            RANK_MIN <= r["rank"] <= RANK_MAX
        )
    )

    if oor:
        return [{
            "type": "invalid_range",
            "detail": (
                f"{oor} rows with 'rank' outside "
                f"valid range {RANK_MIN}..{RANK_MAX}"
            ),
        }]

    if baseline and n < 0.5 * baseline:
        return [{
            "type": "row_count_anomaly",
            "detail": (
                f"row count {n} is "
                f"{1 - n/baseline:.0%} below "
                f"last good batch ({baseline})"
            ),
        }]

    return []


# --------------------------------------------------
# Whitelisted remediation actions
# --------------------------------------------------

def apply_fix(
    action: str,
    rows: list[dict],
    last_good: list[dict],
) -> tuple[list[dict], int]:

    if action == "rename_columns":
        out = []

        for r in rows:
            r = dict(r)

            if (
                "rank_position" in r
                and "rank" not in r
            ):
                r["rank"] = r.pop(
                    "rank_position"
                )

            out.append({
                k: r.get(k)
                for k in EXPECTED
            })

        return out, 0

    if action == "quarantine_null_rows":
        keep = [
            r for r in rows
            if r["rank"] is not None
        ]
        return keep, len(rows) - len(keep)

    if action == "cast_types":
        out = []
        quarantined = 0

        for r in rows:
            r = dict(r)

            try:
                r["rank"] = int(r["rank"])
            except (TypeError, ValueError):
                quarantined += 1
                continue

            out.append(r)

        return out, quarantined

    if action == "dedupe_rows":
        seen = set()
        out = []

        for r in rows:
            if r["id"] not in seen:
                seen.add(r["id"])
                out.append(r)

        return out, len(rows) - len(out)

    if action == "quarantine_out_of_range":
        keep = [
            r for r in rows
            if (
                isinstance(r["rank"], (int, float))
                and RANK_MIN <= r["rank"] <= RANK_MAX
            )
        ]

        return keep, len(rows) - len(keep)

    if action == "reload_last_good_batch":
        return [
            dict(r) for r in last_good
        ], 0

    if action == "accept_partial_batch":
        return rows, 0

    if action == "skip_and_keep_previous":
        return [], 0

    raise ValueError(
        f"unknown action {action}"
    )


# --------------------------------------------------
# Load data: Bronze -> Silver -> Gold
# --------------------------------------------------

_DEMO_TABLES = {"bronze.raw_trends": "pg_temp.pa_demo_raw", "silver.trends_clean": "pg_temp.pa_demo_clean", "gold.trending_terms": "pg_temp.pa_demo_terms", "gold.region_leaders": "pg_temp.pa_demo_leaders"}

def _demo_sql(sql, demo):
    if demo:
        for source, target in _DEMO_TABLES.items():
            sql = sql.replace(source, target)
    return sql

async def run_demo_etl(conn, rows, baseline):
    """Use the same ETL SQL on transaction-scoped temporary tables only."""
    if validate(rows, baseline):
        raise ValueError("Demo input failed validation")
    async with conn.transaction():
        for source, target in _DEMO_TABLES.items():
            await conn.execute(f"CREATE TEMP TABLE {target.split('.')[1]} (LIKE {source} INCLUDING ALL) ON COMMIT DROP")
        await load_bronze(conn, rows, demo=True)
        await load_downstream(conn, demo=True)
        await verify_published(conn, rows, demo=True)
        counts = {key: await conn.fetchval(f"SELECT count(*) FROM {table}") for key, table in _DEMO_TABLES.items()}
        if counts["bronze.raw_trends"] != len(rows):
            raise ValueError("Demo bronze reconciliation failed")
    return counts

async def load_bronze(conn, rows: list[dict], *, demo=False) -> None:

    if not rows:
        raise ValueError("Empty batch")

    recs = [
        (
            r["id"],
            date.fromisoformat(r["refresh_date"]),
            r["region"],
            r["region_id"],
            r["term"],
            date.fromisoformat(r["week"]),
            r["rank"],
            r["score"],
        )
        for r in rows
    ]

    logger.info(
        "Loading %d rows into Neon",
        len(recs)
    )

    await conn.executemany(
        _demo_sql("""
        INSERT INTO bronze.raw_trends
        (
            id, refresh_date, region,
            region_id, term, week, rank, score
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
        ON CONFLICT (id) DO UPDATE SET
            refresh_date=EXCLUDED.refresh_date,
            region=EXCLUDED.region,
            region_id=EXCLUDED.region_id,
            term=EXCLUDED.term,
            week=EXCLUDED.week,
            rank=EXCLUDED.rank,
            score=EXCLUDED.score
        """, demo),
        recs,
    )

    logger.info(
        "Bronze data loaded"
    )

    if not demo:
        await conn.execute(
        _demo_sql("""
        DELETE FROM bronze.raw_trends
        WHERE refresh_date < current_date - 7
        """, demo)
    )


async def load_downstream(conn, *, demo=False, trace=None):
    if trace: trace.event("silver", "Executing SQL: trim region, lowercase and trim term, enforce rank 1–25")
    if not demo:
        await conn.execute(
        _demo_sql("""
        DELETE FROM silver.trends_clean
        WHERE refresh_date < current_date - 7
        """, demo)
    )

    await conn.execute(
        _demo_sql("""
        INSERT INTO silver.trends_clean
        (
            id, refresh_date, region,
            term, week, rank, score
        )
        SELECT
            id,
            refresh_date,
            trim(region),
            lower(trim(term)),
            week,
            rank,
            score
        FROM bronze.raw_trends
        WHERE rank BETWEEN 1 AND 25
        ON CONFLICT (id) DO UPDATE SET
            refresh_date=EXCLUDED.refresh_date,
            region=EXCLUDED.region,
            term=EXCLUDED.term,
            week=EXCLUDED.week,
            rank=EXCLUDED.rank,
            score=EXCLUDED.score
        """, demo)
    )

    logger.info(
        "Silver data loaded"
    )

    if trace:
        trace.sample("silver", await conn.fetch("SELECT * FROM silver.trends_clean ORDER BY id LIMIT 5"))
        trace.event("silver", "Normalization and upsert completed", "completed")
        trace.event("gold", "Aggregating distinct regions, average rank and best rank by term")
    await conn.execute(
        _demo_sql("TRUNCATE gold.trending_terms", demo)
    )

    await conn.execute(
        _demo_sql("""
        INSERT INTO gold.trending_terms
        SELECT
            term,
            count(DISTINCT region),
            round(avg(rank)::numeric, 2),
            min(rank)
        FROM silver.trends_clean
        GROUP BY 1
        ORDER BY 2 DESC, 1 ASC
        LIMIT 25
        """, demo)
    )

    await conn.execute(
        _demo_sql("TRUNCATE gold.region_leaders", demo)
    )

    await conn.execute(
        _demo_sql("""
        INSERT INTO gold.region_leaders
        SELECT DISTINCT ON (region)
            region,
            term,
            score
        FROM silver.trends_clean
        WHERE rank = 1
        ORDER BY region, term, id
        """, demo)
    )

    if trace:
        trace.sample("gold", await conn.fetch("SELECT * FROM gold.trending_terms ORDER BY term LIMIT 5"))
        trace.event("gold", "Trending terms and qualifying regional leaders rebuilt", "completed")


async def publish_ai_layers(conn, res, *, trace=None):
    """Write the Silver/Gold rows produced by the AI ETL agent (validated in its sandbox) into Postgres."""
    from decimal import Decimal
    await conn.execute("DELETE FROM silver.trends_clean WHERE refresh_date < current_date - 7")
    await conn.executemany(
        """INSERT INTO silver.trends_clean (id, refresh_date, region, term, week, rank, score)
           VALUES ($1,$2,$3,$4,$5,$6,$7)
           ON CONFLICT (id) DO UPDATE SET refresh_date=EXCLUDED.refresh_date, region=EXCLUDED.region, term=EXCLUDED.term,
               week=EXCLUDED.week, rank=EXCLUDED.rank, score=EXCLUDED.score""",
        [(r[0], date.fromisoformat(r[1]), r[2], r[3], date.fromisoformat(r[4]), int(r[5]), r[6]) for r in res["silver"]])
    await conn.execute("TRUNCATE gold.trending_terms")
    await conn.executemany("INSERT INTO gold.trending_terms (term, regions, avg_rank, best_rank) VALUES ($1,$2,$3,$4)",
                           [(t[0], int(t[1]), Decimal(str(round(float(t[2]), 2))), int(t[3])) for t in res["gold_terms"]])
    await conn.execute("TRUNCATE gold.region_leaders")
    await conn.executemany("INSERT INTO gold.region_leaders (region, top_term, score) VALUES ($1,$2,$3)",
                           [(l[0], l[1], l[2]) for l in res["gold_leaders"]])
    if trace:
        trace.sample("silver", await conn.fetch("SELECT * FROM silver.trends_clean ORDER BY id LIMIT 5"))
        trace.sample("gold", await conn.fetch("SELECT * FROM gold.trending_terms ORDER BY term LIMIT 5"))


async def verify_published(conn, rows, *, demo=False):
    ids = [r["id"] for r in rows]
    count = await conn.fetchval(_demo_sql("SELECT count(*) FROM silver.trends_clean WHERE id=ANY($1::text[])", demo), ids)
    if count != len(ids):
        raise ValueError("Silver row reconciliation failed")
    mismatch = await conn.fetchval(_demo_sql("""SELECT count(*) FROM bronze.raw_trends b LEFT JOIN silver.trends_clean s USING(id) WHERE s.id IS NULL OR (s.refresh_date,s.region,s.term,s.week,s.rank,s.score) IS DISTINCT FROM (b.refresh_date,trim(b.region),lower(trim(b.term)),b.week,b.rank,b.score)""", demo))
    if mismatch:
        raise ValueError("Silver content reconciliation failed")
    gold = await conn.fetchval(_demo_sql("SELECT count(*) FROM gold.trending_terms", demo))
    expected = await conn.fetchval(_demo_sql("SELECT least(count(DISTINCT term),25) FROM silver.trends_clean", demo))
    if gold != expected:
        raise ValueError("Gold count reconciliation failed")
    mismatch = await conn.fetchval(_demo_sql("""WITH expected AS (SELECT term,count(DISTINCT region)::int AS regions,round(avg(rank)::numeric,2) AS avg_rank,min(rank) AS best_rank FROM silver.trends_clean GROUP BY term ORDER BY regions DESC,term LIMIT 25), diff AS ((SELECT * FROM expected EXCEPT SELECT * FROM gold.trending_terms) UNION ALL (SELECT * FROM gold.trending_terms EXCEPT SELECT * FROM expected)) SELECT count(*) FROM diff""", demo))
    if mismatch:
        raise ValueError("Gold aggregate reconciliation failed")
    mismatch = await conn.fetchval(_demo_sql("""WITH expected AS (SELECT DISTINCT ON (region) region,term,score FROM silver.trends_clean WHERE rank=1 ORDER BY region,term,id), diff AS ((SELECT * FROM expected EXCEPT SELECT * FROM gold.region_leaders) UNION ALL (SELECT * FROM gold.region_leaders EXCEPT SELECT * FROM expected)) SELECT count(*) FROM diff""", demo))
    if mismatch:
        raise ValueError("Gold leader reconciliation failed")

async def load(conn, rows):
    async with conn.transaction():
        await load_bronze(conn, rows)
        await load_downstream(conn)
        await verify_published(conn, rows)
