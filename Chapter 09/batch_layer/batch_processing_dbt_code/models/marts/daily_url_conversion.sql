select
  current_date as dt,
  url,
  sum(view_count) as views,
  sum(purchase_count) as purchases,
  case when sum(view_count) > 0 then sum(purchase_count)::double / sum(view_count) else 0 end as conv_rate
from {{ ref('url_conversion') }}
group by 1,2