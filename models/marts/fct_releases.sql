-- One row per published (non-draft) release on or after 2024-01-01.
-- The lag is computed over ALL releases before filtering to the window, so the first
-- in-window release still measures its gap to the release before it.
with all_releases as (
    select
        *,
        date_diff(
            'day',
            lag(published_at) over (partition by repo order by published_at),
            published_at
        ) as days_since_previous
    from {{ ref('stg_releases') }}
    where published_at is not null
)

select
    repo,
    id,
    release_key,
    tag_name,
    published_at,
    is_prerelease,
    days_since_previous
from all_releases
where published_at >= TIMESTAMPTZ '2024-01-01 00:00:00+00'
