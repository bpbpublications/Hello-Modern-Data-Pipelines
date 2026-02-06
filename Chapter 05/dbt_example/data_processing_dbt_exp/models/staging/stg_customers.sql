-- models/staging/stg_customers.sql
select
    cast(customer_id as string) as customer_id,
    segment,
    registration_date
from {{ source('raw', 'customers') }}