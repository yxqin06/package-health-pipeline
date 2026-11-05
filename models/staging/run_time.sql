-- one row: the pipeline's "run time" = newest fetched_at across all raw tables (UTC).
-- Using data time instead of now() means rebuilding without new data gives identical results.
select timezone('UTC', max(fetched_at)) as run_time
from (
    select fetched_at from {{ source('raw', 'raw_commits') }}
    union all select fetched_at from {{ source('raw', 'raw_pull_requests') }}
    union all select fetched_at from {{ source('raw', 'raw_pr_reviews') }}
    union all select fetched_at from {{ source('raw', 'raw_releases') }}
)
