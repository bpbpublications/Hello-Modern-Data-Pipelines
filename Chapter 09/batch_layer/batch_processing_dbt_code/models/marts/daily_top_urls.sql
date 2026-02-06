select
  current_date as dt,
  url,
  sum("count") as hits
from {{ ref('url_counts') }}
group by 1,2
order by hits desc
limit 50