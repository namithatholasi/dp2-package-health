-- One row per submitted review (repo, id), latest landed copy only.
-- PENDING reviews are dropped: they were never submitted and have no submitted_at.
-- Bot rule applied to the reviewer.
with src as (
    select *
    from {{ source('raw', 'raw_pr_reviews') }}
    qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
)

select
    repo,
    id,
    repo || '/' || id                                                      as review_key,
    regexp_extract(payload ->> '$.pull_request_url', '(\d+)$', 1)::BIGINT  as pr_number,
    repo || '#' || regexp_extract(payload ->> '$.pull_request_url', '(\d+)$', 1) as pr_key,
    payload ->> '$.user.login'                                             as reviewer_login,
    coalesce(
        payload ->> '$.user.type' = 'Bot'
        or payload ->> '$.user.login' like '%[bot]',
        false
    )                                                                      as is_bot,
    payload ->> '$.state'                                                  as state,
    (payload ->> '$.submitted_at')::TIMESTAMPTZ                            as submitted_at,
    fetched_at
from src
where payload ->> '$.state' <> 'PENDING'
