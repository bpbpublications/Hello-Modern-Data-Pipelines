with ranked as (
  select
    current_date as dt,
    user_id,
    url,
    sum("count") as hits,
    row_number() over (partition by user_id order by sum("count") desc, url asc) as rn
  from {{ ref('top_urls_per_user') }}
  group by 1,2,3
)
select dt, user_id, url, hits
from ranked
where rn <= 5