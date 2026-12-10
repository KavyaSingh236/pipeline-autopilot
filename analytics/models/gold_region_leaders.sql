select region, term, score from {{ ref('silver_trends') }}
where rank=1 qualify row_number() over(partition by region order by term,id)=1
