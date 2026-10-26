-- One row per pull request (repo, number), latest landed copy only.
-- Bot rule applied to the PR author (user.type = 'Bot' OR user.login LIKE '%[bot]').
with src as (
    select *
    from {{ source('raw', 'raw_pull_requests') }}
    qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
)

select
    repo,
    id                                                  as number,
    repo || '#' || id                                   as pr_key,
    payload ->> '$.user.login'                          as author_login,
    coalesce(
        payload ->> '$.user.type' = 'Bot'
        or payload ->> '$.user.login' like '%[bot]',
        false
    )                                                   as is_bot,
    payload ->> '$.state'                               as state,
    (payload ->> '$.created_at')::TIMESTAMPTZ           as created_at,
    (payload ->> '$.updated_at')::TIMESTAMPTZ           as updated_at,
    (payload ->> '$.closed_at')::TIMESTAMPTZ            as closed_at,
    (payload ->> '$.merged_at')::TIMESTAMPTZ            as merged_at,
    fetched_at
from src
