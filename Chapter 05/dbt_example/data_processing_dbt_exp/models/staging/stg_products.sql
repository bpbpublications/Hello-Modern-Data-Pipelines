-- models/staging/stg_products.sql
select
    cast(product_id as string) as product_id,
    brand,
    price
from {{ source('raw', 'products') }}