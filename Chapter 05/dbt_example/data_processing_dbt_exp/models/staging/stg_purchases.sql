-- models/staging/stg_purchases.sql
with raw as (
    select
        cast(purchase_id as string) as purchase_id,
        cast(customer_id as string) as customer_id,
        cast(product_id as string) as product_id,
        cast(purchase_amount as double) as purchase_amount,
        {% if target.type == 'duckdb' %}
            strptime(CAST(timestamp AS VARCHAR), '%Y-%m-%d %H:%M:%S') AS purchase_time
        {% elif target.type == 'bigquery' %}
            PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', timestamp) AS purchase_time
        {% endif %}
    from {{ source('raw', 'purchases') }}
    where purchase_amount is not null
      and customer_id is not null
      and product_id is not null
)

select *
from raw