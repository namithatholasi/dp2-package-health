-- Fails if any review was submitted before its pull request was created.
select r.repo, r.pr_number, r.id as review_id, p.created_at as pr_created_at, r.submitted_at
from {{ ref('stg_pr_reviews') }} as r
join {{ ref('stg_pull_requests') }} as p
    on r.repo = p.repo and r.pr_number = p.number
where r.submitted_at < p.created_at
