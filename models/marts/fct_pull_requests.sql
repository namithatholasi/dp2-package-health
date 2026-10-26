-- One row per PR created on or after 2024-01-01, with precalculated flags and durations.
-- PRs still open at run time are kept (is_open = true); their merge/close fields stay NULL.
with run as (
    select max(fetched_at)::TIMESTAMPTZ as run_time
    from {{ source('raw', 'raw_pull_requests') }}
),

prs as (
    select *
    from {{ ref('stg_pull_requests') }}
    where created_at >= TIMESTAMPTZ '2024-01-01 00:00:00+00'
),

-- Reviews that count: not by the PR's own author and not by a bot.
qualifying_reviews as (
    select
        r.repo,
        r.pr_number,
        min(r.submitted_at)            as first_review_at,
        bool_or(r.state = 'APPROVED')  as has_approving_review
    from {{ ref('stg_pr_reviews') }} as r
    join prs as p
        on r.repo = p.repo and r.pr_number = p.number
    where not r.is_bot
      and r.reviewer_login is distinct from p.author_login
    group by r.repo, r.pr_number
),

joined as (
    select
        p.*,
        q.first_review_at,
        coalesce(q.has_approving_review, false)                          as has_approving_review,
        date_diff('second', p.created_at, q.first_review_at) / 3600.0    as hours_to_first_review,
        run.run_time
    from prs as p
    cross join run
    left join qualifying_reviews as q
        on p.repo = q.repo and p.number = q.pr_number
)

select
    repo,
    number,
    pr_key,
    author_login,
    is_bot                                                         as author_is_bot,
    state,
    created_at,
    updated_at,
    closed_at,
    merged_at,
    merged_at is not null                                          as is_merged,
    state = 'closed' and merged_at is null                         as is_closed_unmerged,
    state = 'open'                                                 as is_open,
    first_review_at,
    hours_to_first_review,
    coalesce(hours_to_first_review <= 168, false)                  as reviewed_within_7d,
    case when merged_at is not null
         then date_diff('second', created_at, merged_at) / 3600.0 end  as hours_to_merge,
    case when closed_at is not null
         then date_diff('second', created_at, closed_at) / 3600.0 end  as hours_to_close,
    state = 'open' and updated_at < run_time - interval 180 day    as is_stale,
    has_approving_review,
    run_time
from joined
