select
  current_date as dt,
  category,
  sum(revenue) as revenue,
  sum(units) as units
from {{ ref('category_sales') }}
group by 1,2