-- One row per repo: every metric scored in Task 5 (plus a few Task 4 reports).
-- Every column is a rate, share, median, or slope -- never a raw count -- so a large
-- project cannot win on volume alone.
with run as (
    select
        max(fetched_at)::TIMESTAMPTZ as run_time,
        date_diff('second', TIMESTAMPTZ '2024-01-01 00:00:00+00', max(fetched_at)::TIMESTAMPTZ) / 86400.0
            as window_days
    from {{ source('raw', 'raw_pull_requests') }}
),

pr_metrics as (
    select
        repo,
        median(hours_to_first_review)                                        as median_hours_to_first_review,
        avg(reviewed_within_7d::INT) filter (
            where created_at <= (select run_time from run) - interval 7 day) as pct_reviewed_within_7d,
        avg(has_approving_review::INT) filter (where is_merged)               as pct_merged_with_approval,
        sum(is_merged::INT)::DOUBLE
            / nullif(sum((is_merged or is_closed_unmerged)::INT), 0)         as merge_rate,
        median(hours_to_merge)                                               as median_hours_to_merge,
        coalesce(avg(is_stale::INT) filter (where is_open), 0)               as pct_open_stale
    from {{ ref('fct_pull_requests') }}
    group by repo
),

-- Share of merged human PRs written by the five most prolific authors (concentration).
author_counts as (
    select repo, author_login, count(*) as merged_prs,
           row_number() over (partition by repo order by count(*) desc, author_login) as author_rank
    from {{ ref('fct_pull_requests') }}
    where is_merged and not author_is_bot
    group by repo, author_login
),

concentration as (
    select repo,
           sum(merged_prs) filter (where author_rank <= 5)::DOUBLE / sum(merged_prs) as top5_author_share
    from author_counts
    group by repo
),

-- Trends: monthly slope as a percent of the repo's average month (size-free), complete months only.
trends as (
    select
        repo,
        100 * regr_slope(commits, month_index) / nullif(avg(commits), 0)                         as commit_trend_pct,
        100 * regr_slope(active_contributors, month_index) / nullif(avg(active_contributors), 0) as contributor_trend_pct,
        avg(active_contributors)                                                                 as avg_monthly_contributors
    from {{ ref('mart_repo_monthly') }}
    where not is_partial_month
    group by repo
),

-- Backlog growth over the LAST 12 complete months. Earlier months are skipped because the
-- backlog of in-window PRs starts near zero in Jan 2024 and fills up for a while, which
-- would look like growth in every repo. Lower (shrinking backlog) is healthier.
backlog_trend as (
    select
        repo,
        100 * regr_slope(open_prs, month_index) / nullif(avg(open_prs), 0) as open_backlog_trend_pct
    from {{ ref('mart_repo_monthly') }}
    where not is_partial_month
      and month >= (select max(month) from {{ ref('mart_repo_monthly') }} where not is_partial_month) - interval 11 month
    group by repo
),

commit_rate as (
    select repo, count(*) / ((select window_days from run) / 7.0) as commits_per_week
    from {{ ref('stg_commits') }}
    where committed_at >= TIMESTAMPTZ '2024-01-01 00:00:00+00'
    group by repo
),

release_metrics as (
    select
        repo,
        count(*) / ((select window_days from run) / 365.25)            as releases_per_year,
        stddev_samp(days_since_previous) / nullif(avg(days_since_previous), 0) as release_gap_cv
    from {{ ref('fct_releases') }}
    group by repo
)

select
    p.repo,
    c.commits_per_week,
    t.commit_trend_pct,
    t.contributor_trend_pct,
    t.avg_monthly_contributors,
    p.median_hours_to_first_review,
    p.pct_reviewed_within_7d,
    p.pct_merged_with_approval,
    p.merge_rate,
    p.median_hours_to_merge,
    p.pct_open_stale,
    b.open_backlog_trend_pct,
    coalesce(r.releases_per_year, 0) as releases_per_year,
    r.release_gap_cv,
    k.top5_author_share
from pr_metrics as p
left join commit_rate     as c on p.repo = c.repo
left join trends          as t on p.repo = t.repo
left join release_metrics as r on p.repo = r.repo
left join concentration   as k on p.repo = k.repo
left join backlog_trend   as b on p.repo = b.repo
