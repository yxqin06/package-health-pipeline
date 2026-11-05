-- one row per published release on or after the window start.
-- lag() runs on ALL releases first, so the first in-window release still gets its gap to the one before it.
with all_releases as (
    select
        repo,
        release_id,
        tag_name,
        published_at,
        is_prerelease,
        date_diff('day',
                  lag(published_at) over (partition by repo order by published_at),
                  published_at) as days_since_previous
    from {{ ref('stg_releases') }}
    where published_at is not null
)

select *
from all_releases
where published_at >= timestamptz '{{ var("window_start") }}'
