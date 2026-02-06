select
  date_trunc('month', current_date) as month_start,
  category,
  sum(revenue) as revenue,
  sum(units) as units
from {{ ref('category_sales') }}
group by 1,2