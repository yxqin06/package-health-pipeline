-- one row per published release; drafts are dropped
with src as (
    select * from {{ source('raw', 'raw_releases') }}
)

select
    repo,
    id::BIGINT                                 as release_id,
    payload->>'tag_name'                       as tag_name,
    (payload->>'published_at')::TIMESTAMPTZ    as published_at,
    (payload->>'prerelease')::BOOLEAN          as is_prerelease,
    fetched_at
from src
where not coalesce((payload->>'draft')::BOOLEAN, false)
qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
