-- repo x month from the window start through the run month; months with no activity show 0
with t as (select run_time from {{ ref('run_time') }}),

repos as (select distinct repo from {{ ref('stg_pull_requests') }}),

months as (
    select range::date as month
    from range(
        date '{{ var("window_start") }}',
        date_trunc('month', (select run_time from t))::date + interval 1 month,
        interval 1 month
    )
),

spine as (select repos.repo, months.month from repos cross join months),

opened as (
    select repo, date_trunc('month', created_at)::date as month,
           count(*)                                      as prs_opened,
           median(hours_to_first_review)                 as median_first_review_hours,
           count(distinct author_login) filter (where not author_is_bot) as active_contributors
    from {{ ref('fct_pull_requests') }}
    group by all
),

merged as (
    select repo, date_trunc('month', merged_at)::date as month,
           count(*)               as prs_merged,
           median(hours_to_merge) as median_merge_hours
    from {{ ref('fct_pull_requests') }}
    where is_merged
    group by all
),

closed_unmerged as (
    select repo, date_trunc('month', closed_at)::date as month,
           count(*) as prs_closed_unmerged
    from {{ ref('fct_pull_requests') }}
    where is_closed_unmerged
    group by all
),

commits as (
    select repo, date_trunc('month', committed_at)::date as month,
           count(*) as commits
    from {{ ref('stg_commits') }}
    where committed_at >= timestamptz '{{ var("window_start") }}'
    group by all
)

select
    s.repo,
    s.month,
    row_number() over (partition by s.repo order by s.month) - 1  as month_index,
    coalesce(o.prs_opened, 0)                                      as prs_opened,
    coalesce(m.prs_merged, 0)                                      as prs_merged,
    coalesce(c.prs_closed_unmerged, 0)                             as prs_closed_unmerged,
    coalesce(m.prs_merged, 0)
        / nullif(coalesce(m.prs_merged, 0) + coalesce(c.prs_closed_unmerged, 0), 0)
                                                                   as merge_ratio,
    o.median_first_review_hours,
    m.median_merge_hours,
    coalesce(cm.commits, 0)                                        as commits,
    coalesce(o.active_contributors, 0)                             as active_contributors,
    s.month = date_trunc('month', (select run_time from t))::date  as is_partial_month
from spine s
left join opened o           on o.repo = s.repo and o.month = s.month
left join merged m           on m.repo = s.repo and m.month = s.month
left join closed_unmerged c  on c.repo = s.repo and c.month = s.month
left join commits cm         on cm.repo = s.repo and cm.month = s.month
