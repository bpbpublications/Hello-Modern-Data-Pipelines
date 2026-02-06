-- models/marts/customer_spend.sql
with enriched as (
    select
        p.customer_id,
        p.purchase_time,
        p.purchase_amount,
        pr.price,
        extract(dayofweek from p.purchase_time) as day_of_week,
        pr.price - p.purchase_amount as discount_applied
    from {{ ref('stg_purchases') }} p
    left join {{ ref('stg_products') }} pr on p.product_id = pr.product_id
    left join {{ ref('stg_customers') }} c on p.customer_id = c.customer_id
),

aggregated as (
    select
        customer_id,
        extract(quarter from purchase_time) as quarter,
        sum(purchase_amount) as total_spend,
        count(*) as transaction_count
    from enriched
    group by 1, 2
)

select *
from aggregated