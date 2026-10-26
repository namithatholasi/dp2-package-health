-- Repo x month, January 2024 through the run month. Months with no activity show 0.
-- Each event is counted in the month it happened (opened / merged / closed / committed).
with run as (
    select max(fetched_at)::TIMESTAMPTZ as run_time
    from {{ source('raw', 'raw_pull_requests') }}
),

months as (
    select unnest(generate_series(
        TIMESTAMP '2024-01-01',
        date_trunc('month', run_time)::TIMESTAMP,
        interval 1 month
    ))::DATE as month
    from run
),

repos as (
    select distinct repo from {{ ref('stg_pull_requests') }}
    union
    select distinct repo from {{ ref('stg_commits') }}
),

spine as (
    select r.repo, m.month
    from repos as r
    cross join months as m
),

opened as (
    select
        repo,
        date_trunc('month', created_at)::DATE                      as month,
        count(*)                                                    as prs_opened,
        median(hours_to_first_review)                               as median_first_review_hours,
        count(distinct author_login) filter (where not author_is_bot) as active_contributors
    from {{ ref('fct_pull_requests') }}
    group by 1, 2
),

merged as (
    select
        repo,
        date_trunc('month', merged_at)::DATE  as month,
        count(*)                              as prs_merged,
        median(hours_to_merge)                as median_merge_hours
    from {{ ref('fct_pull_requests') }}
    where is_merged
    group by 1, 2
),

closed_unmerged as (
    select
        repo,
        date_trunc('month', closed_at)::DATE  as month,
        count(*)                              as prs_closed_unmerged
    from {{ ref('fct_pull_requests') }}
    where is_closed_unmerged
    group by 1, 2
),

commits as (
    select
        repo,
        date_trunc('month', committed_at)::DATE  as month,
        count(*)                                 as commits
    from {{ ref('stg_commits') }}
    group by 1, 2
),

-- PRs (created since 2024-01-01) still open at the end of each month: created before the
-- month ended, and not closed until after it (or still open now).
open_at_month_end as (
    select
        s.repo,
        s.month,
        count(f.pr_key) as open_prs
    from spine as s
    left join {{ ref('fct_pull_requests') }} as f
        on f.repo = s.repo
       and f.created_at < (s.month + interval 1 month)::TIMESTAMPTZ
       and (f.closed_at is null or f.closed_at >= (s.month + interval 1 month)::TIMESTAMPTZ)
    group by s.repo, s.month
),

releases as (
    select
        repo,
        date_trunc('month', published_at)::DATE  as month,
        count(*)                                 as releases
    from {{ ref('fct_releases') }}
    group by 1, 2
)

select
    s.repo,
    s.month,
    date_diff('month', DATE '2024-01-01', s.month)                 as month_index,
    coalesce(o.prs_opened, 0)                                      as prs_opened,
    coalesce(m.prs_merged, 0)                                      as prs_merged,
    coalesce(c.prs_closed_unmerged, 0)                             as prs_closed_unmerged,
    coalesce(m.prs_merged, 0)::DOUBLE
        / nullif(coalesce(m.prs_merged, 0) + coalesce(c.prs_closed_unmerged, 0), 0)
                                                                   as merge_ratio,
    o.median_first_review_hours,
    m.median_merge_hours,
    coalesce(k.commits, 0)                                         as commits,
    coalesce(o.active_contributors, 0)                             as active_contributors,
    coalesce(r.releases, 0)                                        as releases,
    coalesce(b.open_prs, 0)                                        as open_prs,
    s.month = date_trunc('month', run.run_time)::DATE              as is_partial_month
from spine as s
cross join run
left join opened          as o on s.repo = o.repo and s.month = o.month
left join merged          as m on s.repo = m.repo and s.month = m.month
left join closed_unmerged as c on s.repo = c.repo and s.month = c.month
left join commits         as k on s.repo = k.repo and s.month = k.month
left join releases        as r on s.repo = r.repo and s.month = r.month
left join open_at_month_end as b on s.repo = b.repo and s.month = b.month
