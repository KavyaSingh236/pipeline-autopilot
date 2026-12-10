"""Deterministic Google-Trends-shaped batch for tests and the offline eval harness (never used in production)."""
import random

REGIONS = ["Dallas-Ft. Worth TX", "Houston TX", "Austin TX", "San Antonio TX", "Tucson AZ", "Phoenix AZ", "Denver CO", "Seattle-Tacoma WA",
           "Portland OR", "Boston MA-Manchester NH", "New York NY", "Atlanta GA", "Miami-Ft. Lauderdale FL", "Chicago IL", "Detroit MI",
           "Minneapolis-St. Paul MN", "St. Louis MO", "Nashville TN", "Charlotte NC", "Las Vegas NV", "Salt Lake City UT", "Orlando-Daytona Beach FL",
           "Cleveland-Akron OH", "Pittsburgh PA", "Sacramento CA"]
TERMS = ["Cowboys", "weather radar", "Taylor Swift", "world series", "election results", "black friday", "nfl scores", "stock market", "iphone 18",
         "thanksgiving recipes", "cyber monday", "gas prices", "powerball", "movie times", "flight status", "lakers", "mavericks", "spurs",
         "christmas lights", "school closings", "ugly sweater", "amazon deals", "traffic", "covid test", "turkey cook time", "football schedule",
         "space launch", "nba standings", "snow forecast", "tv guide", "bitcoin", "ai news", "minecraft", "zelda", "hockey scores", "boxing fight",
         "tax refund", "mortgage rates", "gift ideas", "holiday sales"]


def make_batch(seed=1, regions=25, per_region=5, weeks=("2026-11-22", "2026-11-29")):
    """regions x weeks x per_region rows; terms repeat across weeks like the real dataset."""
    rng = random.Random(seed)
    rows = []
    for i, name in enumerate(REGIONS[:regions]):
        pool = rng.sample(TERMS, per_region + 3)
        for w, week in enumerate(weeks):
            terms = rng.sample(pool, per_region)
            for rank, term in enumerate(terms, 1):
                rows.append({"id": f"{seed}-{i:02d}-{w}-{rank:02d}", "refresh_date": "2026-12-05", "region": name, "region_id": str(500 + i),
                             "term": term, "week": week, "rank": rank, "score": None if rng.random() < 0.06 else float(rng.randint(20, 100))})
    return rows
