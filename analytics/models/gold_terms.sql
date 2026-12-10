select term, count(distinct region) as regions, round(avg(rank),2) as avg_rank, min(rank) as best_rank
from {{ ref('silver_trends') }}
group by term order by regions desc, term limit 25
