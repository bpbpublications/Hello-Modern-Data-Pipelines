{{ config(materialized='table') }}

with base as (
  select day, new_users, returning_users, total_active_users
  from {{ ref('new_vs_returning_users') }}
),
ordered as (
  select
    day,
    new_users,
    returning_users,
    total_active_users,
    sum(new_users) over (order by day) as cum_new_users,
    sum(total_active_users) over (order by day) as cum_active_user_days
  from base
)
select * from ordered order by day