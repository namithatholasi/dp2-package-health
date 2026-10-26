-- One row per commit (repo, sha), latest landed copy only.
-- Bot rule: is_bot = author.type = 'Bot' OR author.login LIKE '%[bot]'.
-- author is null when the commit email isn't linked to a GitHub account; is_bot is then false.
with src as (
    select *
    from {{ source('raw', 'raw_commits') }}
    qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
)

select
    repo,
    id                                                    as sha,
    repo || '@' || id                                     as commit_key,
    payload ->> '$.author.login'                          as author_login,
    coalesce(
        payload ->> '$.author.type' = 'Bot'
        or payload ->> '$.author.login' like '%[bot]',
        false
    )                                                     as is_bot,
    (payload ->> '$.commit.author.date')::TIMESTAMPTZ     as committed_at,
    fetched_at
from src
