select id, refresh_date, trim(region) as region, lower(trim(term)) as term, week, rank, score
from {{ source('bronze','raw_trends') }}
where rank between 1 and 25
