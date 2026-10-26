-- One row per published release (repo, id), latest landed copy only. Drafts are dropped.
with src as (
    select *
    from {{ source('raw', 'raw_releases') }}
    qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
)

select
    repo,
    id,
    repo || '/' || id                               as release_key,
    payload ->> '$.tag_name'                        as tag_name,
    (payload ->> '$.published_at')::TIMESTAMPTZ     as published_at,
    (payload ->> '$.prerelease')::BOOLEAN           as is_prerelease,
    fetched_at
from src
where not coalesce((payload ->> '$.draft')::BOOLEAN, false)
