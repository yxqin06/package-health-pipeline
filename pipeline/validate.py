# Task 4: end-to-end checks (landing files -> raw tables -> staging) and descriptive stats
import pandas as pd
from pipeline.db import read_rows

# raw table -> (staging model, the filter staging applies) so the counts can be compared fairly
STAGING = {
    "raw_commits":       ("stg_commits",       "true"),
    "raw_pull_requests": ("stg_pull_requests", "true"),
    "raw_pr_reviews":    ("stg_pr_reviews",    "(payload->>'state') <> 'PENDING'"),
    "raw_releases":      ("stg_releases",      "not coalesce((payload->>'draft')::BOOLEAN, false)"),
}


def check_completeness(con, log):
    """Return a list of failure messages (empty = all good)."""
    failures = []
    for table, rows in read_rows().items():
        # 1. every distinct (repo, id) in data/raw/ is in the raw table
        on_disk = pd.DataFrame(sorted({(r[0], r[1]) for r in rows}), columns=["repo", "id"])
        for repo, n_disk, n_found in con.sql(f"""
                SELECT d.repo, count(*), count(t.id)
                FROM on_disk d LEFT JOIN {table} t ON t.repo = d.repo AND t.id = d.id
                GROUP BY d.repo ORDER BY d.repo""").fetchall():
            log.info(f"{table} {repo}: {n_disk} distinct ids in data/raw, {n_found} in table")
            if n_found != n_disk:
                failures.append(f"{table} {repo}: {n_disk - n_found} landed records missing from table")

        # 2. raw row count matches the staging model (after the filters staging applies)
        stg, keep = STAGING[table]
        for repo, n_raw, n_kept, n_stg in con.sql(f"""
                SELECT r.repo, r.n_raw, r.n_kept, coalesce(s.n, 0)
                FROM (SELECT repo, count(*) AS n_raw, count(*) FILTER (WHERE {keep}) AS n_kept
                      FROM {table} GROUP BY repo) r
                LEFT JOIN (SELECT repo, count(*) AS n FROM {stg} GROUP BY repo) s USING (repo)
                ORDER BY r.repo""").fetchall():
            log.info(f"{table} -> {stg} {repo}: raw {n_raw}, after filter {n_kept}, staging {n_stg}")
            if n_kept != n_stg:
                failures.append(f"{stg} {repo}: expected {n_kept} rows, found {n_stg}")

    # 3. every repo has commits in every complete month (current month exempt)
    empty = con.sql("""
        SELECT repo, strftime(month, '%Y-%m') FROM mart_repo_monthly
        WHERE NOT is_partial_month AND commits = 0 ORDER BY 1, 2""").fetchall()
    for repo, month in empty:
        failures.append(f"{repo}: no commits in {month}")
    log.info(f"Months with zero commits (complete months only): {len(empty)}")
    return failures


def flag_outliers(con, log):
    """Tukey far-out fence per repo: value > Q3 + 3 * IQR. Flagged values are logged and KEPT."""
    merge = con.sql("""
        WITH f AS (
            SELECT repo, quantile_cont(hours_to_merge, 0.25) AS q1, quantile_cont(hours_to_merge, 0.75) AS q3
            FROM fct_pull_requests WHERE is_merged GROUP BY repo)
        SELECT p.repo, p.pr_number, round(p.hours_to_merge, 1) AS hours_to_merge,
               round(p.hours_to_merge / 24, 1) AS days_to_merge, round(f.q3 + 3 * (f.q3 - f.q1), 1) AS cutoff_hours
        FROM fct_pull_requests p JOIN f USING (repo)
        WHERE p.hours_to_merge > f.q3 + 3 * (f.q3 - f.q1)
        ORDER BY p.repo, p.hours_to_merge DESC""").df()

    weekly = con.sql("""
        WITH w AS (
            SELECT repo, date_trunc('week', committed_at)::DATE AS week,
                   count(*) AS commits, count(*) FILTER (WHERE is_bot) AS bot_commits
            FROM stg_commits WHERE committed_at >= (SELECT min(month) FROM mart_repo_monthly)
            GROUP BY ALL),
        f AS (SELECT repo, quantile_cont(commits, 0.25) AS q1, quantile_cont(commits, 0.75) AS q3
              FROM w GROUP BY repo)
        SELECT w.repo, w.week, w.commits, w.bot_commits, round(f.q3 + 3 * (f.q3 - f.q1), 1) AS cutoff
        FROM w JOIN f USING (repo)
        WHERE w.commits > f.q3 + 3 * (f.q3 - f.q1)
        ORDER BY w.repo, w.commits DESC""").df()

    log.info("Outlier rule: value > Q3 + 3*IQR within each repo (Tukey far-out fence). Flagged rows are kept.")
    for name, df in [("time to merge", merge), ("weekly commits", weekly)]:
        counts = df.groupby("repo").size().to_dict() if len(df) else {}
        log.info(f"{name} outliers per repo: {counts}")
        if len(df):
            log.info(f"{name} outliers (top 10 per repo):\n"
                     + df.groupby("repo").head(10).to_string(index=False))
    return merge, weekly


def describe(con, log):
    """Per-repo descriptive stats read from the marts (durations are not recomputed)."""
    stats = con.sql("""
        SELECT p.repo,
               round(median(hours_to_first_review), 1)              AS median_first_review_h,
               round(quantile_cont(hours_to_first_review, 0.9), 1)  AS p90_first_review_h,
               round(median(hours_to_merge), 1)                     AS median_merge_h,
               round(quantile_cont(hours_to_merge, 0.9), 1)         AS p90_merge_h,
               round(any_value(h.commits_per_week), 1)              AS commits_per_week,
               round(any_value(h.releases_per_year), 1)             AS releases_per_year
        FROM fct_pull_requests p JOIN mart_health_inputs h USING (repo)
        GROUP BY p.repo ORDER BY p.repo""").df()
    log.info("Descriptive statistics (hours; NULL durations = unreviewed / unmerged PRs are excluded):\n"
             + stats.to_string(index=False))
    return stats
