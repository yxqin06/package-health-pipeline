-- one row per PR created on or after the window start; open PRs are kept with NULL close/merge times
with prs as (
    select * from {{ ref('stg_pull_requests') }}
    where created_at >= timestamptz '{{ var("window_start") }}'
),

-- first review and approval by someone other than the PR author, excluding bots
reviews as (
    select
        r.repo,
        r.pr_number,
        min(r.submitted_at)            as first_review_at,
        bool_or(r.state = 'APPROVED')  as has_approving_review
    from {{ ref('stg_pr_reviews') }} r
    join prs p
      on p.repo = r.repo and p.pr_number = r.pr_number
    where not r.is_bot
      and r.reviewer_login is distinct from p.author_login
    group by r.repo, r.pr_number
)

select
    p.repo,
    p.pr_number,
    p.pr_key,
    p.author_login,
    p.is_bot                                                        as author_is_bot,
    p.state,
    p.created_at,
    p.updated_at,
    p.closed_at,
    p.merged_at,
    p.merged_at is not null                                         as is_merged,
    p.state = 'closed' and p.merged_at is null                      as is_closed_unmerged,
    p.state = 'open'                                                as is_open,
    r.first_review_at,
    date_diff('second', p.created_at, r.first_review_at) / 3600.0  as hours_to_first_review,
    coalesce(date_diff('second', p.created_at, r.first_review_at) / 3600.0 <= 168, false)
                                                                    as reviewed_within_7d,
    date_diff('second', p.created_at, p.merged_at) / 3600.0        as hours_to_merge,
    date_diff('second', p.created_at, p.closed_at) / 3600.0        as hours_to_close,
    p.state = 'open' and p.updated_at < t.run_time - interval 180 day
                                                                    as is_stale,
    coalesce(r.has_approving_review, false)                         as has_approving_review
from prs p
left join reviews r
  on r.repo = p.repo and r.pr_number = p.pr_number
cross join {{ ref('run_time') }} t
