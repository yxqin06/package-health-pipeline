-- one row per submitted review; PENDING reviews have no submitted_at and are dropped
with src as (
    select * from {{ source('raw', 'raw_pr_reviews') }}
)

select
    repo,
    id::BIGINT                                                     as review_id,
    regexp_extract(payload->>'pull_request_url', '(\d+)$', 1)::INT as pr_number,
    repo || '#' || regexp_extract(payload->>'pull_request_url', '(\d+)$', 1) as pr_key,
    payload->'user'->>'login'                                      as reviewer_login,
    payload->>'state'                                              as state,
    (payload->>'submitted_at')::TIMESTAMPTZ                        as submitted_at,
    coalesce(
        (payload->'user'->>'type') = 'Bot'
        or (payload->'user'->>'login') like '%[bot]',
        false
    )                                                              as is_bot,
    fetched_at
from src
where (payload->>'state') <> 'PENDING'
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
