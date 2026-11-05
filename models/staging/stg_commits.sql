-- one row per commit; author fields come from the linked GitHub account (null if the email isn't linked)
with src as (
    select * from {{ source('raw', 'raw_commits') }}
)

select
    repo,
    id                                                  as sha,
    payload->'author'->>'login'                         as author_login,
    (payload->'commit'->'author'->>'date')::TIMESTAMPTZ as committed_at,
    coalesce(
        (payload->'author'->>'type') = 'Bot'
        or (payload->'author'->>'login') like '%[bot]',
        false
    )                                                   as is_bot,
    fetched_at
from src
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
