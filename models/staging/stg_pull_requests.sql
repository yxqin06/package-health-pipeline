-- one row per pull request; closed_at / merged_at stay NULL for open PRs
with src as (
    select * from {{ source('raw', 'raw_pull_requests') }}
)

select
    repo,
    id::INT                                       as pr_number,
    repo || '#' || id                             as pr_key,  -- PR numbers repeat across repos

    payload->'user'->>'login'                     as author_login,
    payload->>'state'                             as state,
    (payload->>'created_at')::TIMESTAMPTZ         as created_at,
    (payload->>'updated_at')::TIMESTAMPTZ         as updated_at,
    (payload->>'closed_at')::TIMESTAMPTZ          as closed_at,
    (payload->>'merged_at')::TIMESTAMPTZ          as merged_at,
    coalesce(
        (payload->'user'->>'type') = 'Bot'
        or (payload->'user'->>'login') like '%[bot]',
        false
    )                                             as is_bot,
    fetched_at
from src
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
