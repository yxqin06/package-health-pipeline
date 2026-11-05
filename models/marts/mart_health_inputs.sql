-- one row per repo; every column is a rate, share, median, or slope (never a raw count)
with t as (
    select run_time,
           date_diff('day', timestamptz '{{ var("window_start") }}', run_time) as window_days
    from {{ ref('run_time') }}
),

prs as (select * from {{ ref('fct_pull_requests') }}),

pr_metrics as (
    select
        repo,
        -- Responsiveness
        median(hours_to_first_review)                                       as median_hours_to_first_review,
        avg(reviewed_within_7d::INT) filter (where created_at <= (select run_time from t) - interval 7 day)
                                                                            as pct_reviewed_within_7d,
        avg(has_approving_review::INT) filter (where is_merged)             as pct_merged_with_approval,
        -- Throughput
        median(hours_to_merge)                                              as median_hours_to_merge,
        count(*) filter (where is_merged)
            / nullif(count(*) filter (where is_merged or is_closed_unmerged), 0) as merge_rate,
        -- Backlog
        avg(is_stale::INT) filter (where is_open)                           as pct_open_stale
    from prs
    group by repo
),

monthly as (
    select
        repo,
        regr_slope(commits, month_index)  as commit_trend,       -- commits/month change per month
        avg(commits)                      as avg_monthly_commits,
        avg(active_contributors)          as avg_monthly_active_contributors,
        regr_slope(prs_opened - prs_merged - prs_closed_unmerged, month_index)
                                          as open_pr_growth_trend -- change in net backlog added per month
    from {{ ref('mart_repo_monthly') }}
    where not is_partial_month
    group by repo
),

commit_rate as (
    select repo,
           count(*) / ((select window_days from t) / 7.0) as commits_per_week
    from {{ ref('stg_commits') }}
    where committed_at >= timestamptz '{{ var("window_start") }}'
    group by repo
),

release_metrics as (
    select repo,
           count(*) / ((select window_days from t) / 365.25)          as releases_per_year,
           stddev_samp(days_since_previous) / nullif(avg(days_since_previous), 0)
                                                                     as release_interval_cv
    from {{ ref('fct_releases') }}
    group by repo
)

select
    p.repo,
    -- Activity
    c.commits_per_week,
    m.commit_trend,
    m.commit_trend / nullif(m.avg_monthly_commits, 0)  as commit_trend_pct,  -- size-normalized slope
    -- Responsiveness
    p.median_hours_to_first_review,
    p.pct_reviewed_within_7d,
    p.pct_merged_with_approval,
    -- Throughput
    p.median_hours_to_merge,
    p.merge_rate,
    -- Backlog
    p.pct_open_stale,
    m.open_pr_growth_trend,
    -- Release cadence
    r.releases_per_year,
    r.release_interval_cv,
    -- Contributor base
    m.avg_monthly_active_contributors
from pr_metrics p
left join commit_rate c     on c.repo = p.repo
left join monthly m         on m.repo = p.repo
left join release_metrics r on r.repo = p.repo
