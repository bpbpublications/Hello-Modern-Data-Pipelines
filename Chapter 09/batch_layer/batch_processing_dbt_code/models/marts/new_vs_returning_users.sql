{{ config(materialized='table') }}

with daily_users as (
    -- one row per user per day (ignore url granularity here)
    select
        dt as day,
        user_id
    from {{ ref('daily_top_urls_per_user') }}
    group by 1, 2
),
first_seen as (
    -- first day each user ever appeared
    select
        user_id,
        min(day) as first_day
    from daily_users
    group by 1
)
select
    d.day,
    count(*) filter (where d.day = f.first_day) as new_users,
    count(*) filter (where d.day > f.first_day) as returning_users,
    count(*)                                     as total_active_users
from daily_users d
join first_seen f using (user_id)
group by 1
order by 1