# Open Source Package Health Pipeline
Ashley Qin (mhx7tz) | Package set A: numpy/numpy, networkx/networkx, statsmodels/statsmodels

The assignment spec is in [ASSIGNMENT.md](ASSIGNMENT.md).

## Setup
1. `python -m venv .venv && source .venv/bin/activate` (Python 3.13)
2. `pip install -r requirements.txt`
3. GitHub token: `export GH_PAT=<your token>`, or Prefect Secret block `mhx7tz-pat`.
   The code checks `GH_PAT` first, then the block.
4. `prefect profile use uvasds` (to log to https://sds-prefect.pods.uvarc.io)

## Run
```
python main.py
```
The flow `mhx7tz-package-health-flow` runs six tasks in order:
`extract → load → dbt_build → validate → model → plot`. Each task logs to the Prefect logger and to
its own file in `logs/` (`extract.log`, `load.log`, `dbt_build.log`, `validate.log`, `model.log`,
`plot.log`); dbt writes its own log to `logs/dbt.log`.

**Expected runtime**
| Run | Requests | Runtime |
|---|---|---|
| Full run (Jan 2024 to now, 3 repos) | 8,174 | ≈ 70 min (I interrupted it after 10.8 min, and the resumed run took 58.6 min) |
| Incremental run | 97 | ≈ 1 min |
| Rerun with no new data (resume, all pages on disk) | 0 | ≈ 40 s |

Most of the full run is review calls (one per PR). No rate-limit sleeps happened: the busiest hour was about
4,000 requests, under the 5,000/hour limit.

## Project structure
```
package-health-pipeline/
├── main.py            # Prefect @tasks and @flow
├── pipeline/
│   ├── config.py      # repos, window start, paths, overlap
│   ├── github_api.py  # HTTP client, rate limits, pagination, landing files, API odometer
│   ├── db.py          # DuckDB raw tables, reading landing files, watermarks
│   ├── validate.py    # Task 4 checks and descriptive stats
│   ├── model.py       # Task 5 scoring
│   ├── plots.py       # Task 6 plots
│   └── tasklog.py     # logs to the Prefect logger and logs/<task>.log
├── models/staging/    # sources.yml, stg_* models, run_time, schema.yml
├── models/marts/      # fct_* and mart_* models, schema.yml
├── tests/             # dbt singular tests
└── plots/             # PNG output
```

## Task 1: Extract
**Landing layout:** `data/raw/<owner>__<repo>/<endpoint>/page_NNNN.json`. Reviews go under
`reviews/<pr_number>/page_NNNN.json` because they are fetched one PR at a time. Each file holds the request
metadata (repo, endpoint, url, page, fetched_at, next_url) and the unmodified response body in `data`.

**Design choices**
- **`next_url` in each file:** I save the `Link: rel="next"` URL with the page. On resume, the code reads
  page 1 from disk, follows its saved `next_url` to page 2 on disk, and so on, without making a request.
  It only goes back to the API when the next page isn't on disk, so a resumed run makes 0 requests
  for endpoints that already finished. This is an extra metadata field; `data` is still the unmodified response.
- **No half-written files:** each page is written to a temp file and then renamed with `os.replace`. A crash during the write leaves either no file or the old one and never a partial JSON. If a file
  still fails to parse, `load_page` returns None and that page is fetched again.
- **PR stop rule:** pulls are requested with `state=all&sort=updated&direction=desc`, so the most recently
  updated PRs come first. Pagination stops once the last PR on a page was updated before the start of the
  window (or before the watermark minus the overlap on incremental runs). Everything after that point is older,
  so it doesn't need to be fetched. `updated_at` is used because any change to a PR (comment, review,
  merge) updates it, and a PR created in 2023 can still be updated in 2024.
- **Reviews:** one `/pulls/{n}/reviews` call per PR that was created on or after 2024-01-01 *and* was updated
  since the watermark. On the first run that means every PR created in the window. On incremental runs it means
  only new or updated PRs (87 review calls instead of 7,960).
- **Releases are fetched in full:** the releases endpoint has no `since` parameter, and the whole history is
  small (1–2 pages per repo). Fetching all of it also lets `fct_releases` compute the gap from the first
  in-window release back to the release before it.
- **Rate limits:** every request goes through `get()`. If `X-RateLimit-Remaining` drops below 10, it sleeps
  until `X-RateLimit-Reset`. On a secondary limit (403/429), it sleeps for `Retry-After` and raises, and the
  task's retries (30 s, 2 min, 10 min) resume from disk. The token is sent as a Bearer header.

**Record counts (full run):**
| repo | commits | pulls | reviews | releases |
|---|---|---|---|---|
| numpy/numpy | 7,744 | 5,900 | 10,673 (5,543 PRs) | 149 |
| statsmodels/statsmodels | 3,381 | 1,300 | 823 (1,124 PRs) | 32 |
| networkx/networkx | 904 | 1,500 | 4,194 (1,293 PRs) | 67 |

### Resumability evidence
Interrupted run (Ctrl-C during numpy reviews, after 10.8 minutes):
```
21:31:38.161 | INFO | Task run 'extract-3af' - No _LOADED: resuming from files on disk
21:31:38.163 | INFO | Task run 'extract-3af' - Watermarks: none (first run, full window)
21:32:06.107 | INFO | Task run 'extract-3af' - numpy/numpy commits: 7744 records, 78 requests
21:33:03.364 | INFO | Task run 'extract-3af' - numpy/numpy pulls: 5900 records, 59 requests
21:33:04.906 | INFO | Task run 'extract-3af' - numpy/numpy releases: 149 records, 2 requests
^C
```
Resumed run: the same endpoints make 0 requests, and numpy reviews only fetch the PRs not already on disk
(4,021 requests for 5,543 PRs, because 1,522 were saved before the Ctrl-C):
```
21:42:30.138 | INFO | Task run 'extract-f29' - No _LOADED: resuming from files on disk
21:42:30.139 | INFO | Task run 'extract-f29' - Watermarks: none (first run, full window)
21:42:30.356 | INFO | Task run 'extract-f29' - numpy/numpy commits: 7744 records, 0 requests
21:42:30.915 | INFO | Task run 'extract-f29' - numpy/numpy pulls: 5900 records, 0 requests
21:42:30.931 | INFO | Task run 'extract-f29' - numpy/numpy releases: 149 records, 0 requests
22:24:54.384 | INFO | Task run 'extract-f29' - numpy/numpy reviews: 10673 records across 5543 PRs, 4021 requests
22:40:54.525 | INFO | Task run 'extract-f29' - API odometer: 6512 requests this run (full)
```

## Task 2: Load
Tables `raw_commits`, `raw_pull_requests`, `raw_pr_reviews`, `raw_releases` each store
`repo, id, updated_at, fetched_at, source_file, payload JSON` with `PRIMARY KEY (repo, id)`, and are loaded with
`INSERT OR REPLACE` (an upsert, no blind inserts). The same PR can show up on two pages if it is updated
while paginating, so within a batch only the newest `fetched_at` per id is kept
(`QUALIFY row_number() OVER (PARTITION BY repo, id ORDER BY fetched_at DESC) = 1`).
`_load_state` (one row per repo and endpoint, with the newest `updated_at` and the load time) is updated only
after every table loads. After that, `data/raw/_LOADED` is created.

**Resume or start fresh:** if `_LOADED` exists, the last run loaded everything, so extract deletes `data/raw/`
and fetches from the watermarks. If it doesn't exist, the last run stopped early, so extract keeps the files and resumes.

**Watermarks / overlap:** `since = max(watermark − 3 days, WINDOW_START)`, where the watermark is
`max(updated_at)` from `_load_state`. The 3-day overlap covers records whose timestamps arrive slightly out of
order (e.g. a commit authored before it was pushed). Re-fetching a few days of records is safe because the
load is an upsert and so an overlapping record replaces itself and doesn't make a duplicate.

### Idempotency evidence
First load (full run):
```
raw_commits: 12029 records read, rows 0 -> 12029
raw_pull_requests: 8700 records read, rows 0 -> 8700
raw_pr_reviews: 15690 records read, rows 0 -> 15690
raw_releases: 248 records read, rows 0 -> 248
```
Running Task 2 again on the same files (I deleted `_LOADED` so extract resumed from disk with 0 requests):
```
raw_commits: 12029 records read, rows 12029 -> 12029
raw_pull_requests: 8700 records read, rows 8700 -> 8700
raw_pr_reviews: 15690 records read, rows 15690 -> 15690
raw_releases: 248 records read, rows 248 -> 248
API odometer: 0 requests this run (incremental)
```
The odometer says "incremental" because watermarks existed, but with no `_LOADED` the run resumed from the files
already on disk, so it made 0 requests and loaded identical data.

### Incremental run
```
Found _LOADED: starting fresh from watermarks
numpy/numpy commits: 15 records, 1 requests
numpy/numpy pulls: 100 records, 1 requests
numpy/numpy reviews: 166 records across 43 PRs, 43 requests
statsmodels/statsmodels reviews: 3 records across 26 PRs, 26 requests
networkx/networkx reviews: 34 records across 18 PRs, 18 requests
API odometer: 97 requests this run (incremental)
raw_commits: 43 records read, rows 12029 -> 12029
raw_pull_requests: 300 records read, rows 8700 -> 8700
raw_pr_reviews: 203 records read, rows 15690 -> 15691
```
The incremental run fetched only records updated since the watermark (minus the overlap), and the upsert
updated existing rows in place. One new review was added.

| Run | Requests |
|---|---|
| Full (interrupted 1,662 + resumed 6,512) | 8,174 |
| Incremental | 97 |

## Task 3: dbt models
`dbt build` runs inside the flow through `PrefectDbtRunner` (task `dbt_build`), which raises if any model or test
fails. Result on the full data: **PASS=52, WARN=0, ERROR=0** (9 models, 43 tests).

| Model | Grain | Notes |
|---|---|---|
| `run_time` | 1 row | `max(fetched_at)` across all raw tables (UTC), used as "run time" so a rebuild without new data gives the same results |
| `stg_commits` | commit | `sha`, `author_login`, `committed_at` (from `commit.author.date`), `is_bot` |
| `stg_pull_requests` | PR | `pr_number`, `pr_key`, author, `state`, `created_at/updated_at/closed_at/merged_at`, `is_bot` |
| `stg_pr_reviews` | review | `pr_number` parsed from the end of `pull_request_url`; PENDING reviews dropped |
| `stg_releases` | release | `tag_name`, `published_at`, `is_prerelease`; drafts dropped |
| `fct_pull_requests` | PR created ≥ 2024-01-01 | `is_merged`, `is_closed_unmerged`, `is_open`, `first_review_at`, `hours_to_first_review`, `reviewed_within_7d`, `hours_to_merge`, `hours_to_close`, `is_stale`, `has_approving_review` |
| `fct_releases` | release ≥ 2024-01-01 | `days_since_previous` (the `lag` is computed before filtering to the window), `is_prerelease` |
| `mart_repo_monthly` | repo × month | Month spine from `range()` crossed with the repos, so months with no activity show 0 |
| `mart_health_inputs` | repo | Only rates, shares, medians, and slopes (inputs to Task 5) |

All timestamps are cast with `::TIMESTAMPTZ`, and every staging model keeps the latest row per `(repo, id)`.
`profiles.yml` sets `TimeZone: UTC` so month buckets are UTC months.

**Bot rule:** `is_bot = user.type = 'Bot' OR user.login LIKE '%[bot]'`, applied to the PR author, the reviewer,
and the commit author. It is wrapped in `coalesce(..., false)`: a commit whose email isn't linked to a GitHub
account has a NULL login, and `NULL = 'Bot'` is NULL, not false. Without the coalesce, `WHERE NOT is_bot` would
drop those rows without any error.

**Open items:** PRs still open at run time stay in `fct_pull_requests` with `is_open = true` and NULL
`closed_at`, `merged_at`, `hours_to_merge`, and `hours_to_close`. They aren't dropped or given a fake close
date. Since medians in DuckDB skip NULLs, `median(hours_to_merge)` covers only PRs that actually merged, and
`median(hours_to_first_review)` covers only PRs that got a review. Open PRs are measured separately through
`is_stale` / `pct_open_stale`.

**Tests**
- Generic: `unique` + `not_null` on every primary key (`sha`, `pr_key`, `review_id`, `release_id`). PR numbers
  repeat across repos, so `pr_key = repo#number`. Also `relationships` from `stg_pr_reviews.pr_key` to
  `stg_pull_requests.pr_key`, and `accepted_values` on PR state (`open`, `closed`) and review state.
- Singular: `assert_pr_closed_after_created` (no PR closed or merged before it was created) and
  `assert_review_after_pr_created` (no review submitted before its PR was created). Both pass, and their
  results print to the screen and to `logs/dbt.log`.

## Task 4: Validation / descriptive statistics
Task 4 is a Python task (`validate`, in `pipeline/validate.py`) that reads the database and `data/raw/` directly.
It raises if any check fails.

**Completeness checks (all passed):**
- Every distinct `(repo, id)` in `data/raw/` is in its raw table (checked per repo and endpoint).
- Raw row count = staging row count for each repo, after the filters staging applies (PENDING reviews, draft releases). For example,
  `raw_pr_reviews -> stg_pr_reviews numpy/numpy: raw 10674, after filter 10674, staging 10674`.
- Every repo has commits in every complete month of the window: `Months with zero commits (complete months only): 0`.

**Descriptive statistics** (from `fct_pull_requests` and `mart_health_inputs`; durations are not recomputed):
| repo | median first review (h) | p90 first review (h) | median merge (h) | p90 merge (h) | commits / week | releases / year |
|---|---|---|---|---|---|---|
| networkx/networkx | 13.1 | 251.6 | 60.6 | 1,067.5 | 6.1 | 4.6 |
| numpy/numpy | 7.5 | 170.3 | 5.9 | 237.0 | 52.0 | 14.8 |
| statsmodels/statsmodels | 14.0 | 485.1 | 5.0 | 277.3 | 22.5 | 2.1 |

The p90 is 10–20× the median for every repo, so these durations are heavily right-skewed, which why I used
medians, not means.

**Outliers.** Cutoff: value > Q3 + 3 × IQR, computed separately for each repo.
Per repo, so numpy's fast merges don't set networkx's threshold.
- *Time to merge:* flagged 580 numpy PRs (cutoff 157 h), 150 statsmodels (cutoff 96 h), 68 networkx (cutoff
  1,256 h). The longest were numpy #26214 (907 days), statsmodels #9297 (787 days), and networkx #7475 (690 days).
- *Weekly commits:* flagged 1 networkx week (29 commits, week of 2024-07-01), 1 numpy week (171, week of 2025-10-13),
  and 10 statsmodels weeks from July to October 2026 (up to 364 commits a week, with almost no bot commits).
  The statsmodels burst is real human work: one maintainer (`bashtage`) made 1,789 commits and opened 358 PRs
  from July 2026 on.

**Decision: keep all of them.** They were real events, not data errors. A PR that takes two years to merge is part of
that project, and dropping it would make slow projects look healthier than they are. The score uses
medians and shares, which outliers barely move. One note: the statsmodels burst raises its commit trend
(see Task 5).

## Task 5: Health score

### Metrics
All metrics are read from `mart_health_inputs`. Each is a share, median, rate, or
size-normalized slope and not a raw count, so a large project like numpy can't win on volume.

| Dimension | Metric | Definition | Healthier when |
|---|---|---|---|
| Activity (trend) | `commit_trend_pct` | Regression slope of monthly commits over complete months / average monthly commits (% change per month) | Higher |
| Responsiveness | `median_hours_to_first_review` | Median hours from PR opened to first review by someone other than the author, excluding bots | Lower |
| Responsiveness | `pct_reviewed_within_7d` | Share of PRs (opened ≥ 7 days before run time) reviewed within 7 days | Higher |
| Throughput | `merge_rate` | Merged / (merged + closed unmerged) | Higher |
| Throughput | `median_hours_to_merge` | Median hours from opened to merged, merged PRs only | Lower |
| Backlog | `pct_open_stale` | Share of open PRs with no activity in 180+ days | Lower |
| Release cadence | `releases_per_year` | Releases in window / (window days / 365.25) | Higher |
| Release cadence | `release_interval_cv` | Std dev / mean of days between releases (regularity) | Lower |

`commits_per_week` is reported in Task 4 but left out of the score because it measures project size.
`commit_trend_pct` is the **trend component**: it captures direction of change over the full window.

### Scoring model
1. **Standardize:** each metric is converted to a z-score across the three repos and multiplied by −1 when
   lower is healthier, so a higher z always means healthier.
2. **Subscores:** each dimension's subscore is the mean z of its metrics.
3. **Score:** a weighted sum of the subscores.

A NULL metric (e.g. a repo with no open PRs has no stale share) is set to z = 0, average,
so a missing value doesn't reward or punish a repo.

### Weights
| Dimension | Weight | Why |
|---|---|---|
| Responsiveness | 0.25 | How quickly contributors get feedback; slow reviews drive contributors away |
| Throughput | 0.25 | If contributions actually land, and how fast |
| Backlog | 0.20 | A growing count of stale PRs shows maintainers falling behind |
| Activity trend | 0.15 | Direction of development, but a falling trend can just mean a mature library is stabilizing |
| Release cadence | 0.15 | Matters to users, but established libraries release on their own schedule |

### Inputs
| repo | commit_trend_pct | median h to first review | pct reviewed ≤ 7d | merge_rate | median h to merge | pct open stale | releases / yr | release CV |
|---|---|---|---|---|---|---|---|---|
| networkx/networkx | −0.002 | 13.1 | 0.714 | 0.692 | 60.6 | 0.598 | 4.57 | 1.203 |
| numpy/numpy | −0.008 | 7.5 | 0.349 | 0.845 | 5.9 | 0.320 | 14.77 | 0.472 |
| statsmodels/statsmodels | 0.108 | 14.0 | 0.122 | 0.899 | 5.0 | 0.463 | 2.11 | 0.586 |

### Ranking
| rank | repo | score | responsiveness | throughput | backlog | activity | release cadence |
|---|---|---|---|---|---|---|---|
| 1 | numpy/numpy | 0.480 | 0.496 | 0.435 | 1.01 | −0.625 | 0.926 |
| 2 | statsmodels/statsmodels | 0.118 | −0.808 | 0.701 | −0.02 | 1.153 | −0.162 |
| 3 | networkx/networkx | −0.598 | 0.312 | −1.136 | −0.99 | −0.528 | −0.763 |

**numpy** ranks first because it is above average on four of five dimensions: the fastest first review, the fewest
stale open PRs, and frequent, regular releases. Its only weak spot is a flat commit trend, which is expected for a
mature library. **statsmodels** ranks second. It has the best throughput (90% merge rate, 5 h median merge) and the
best trend, but the worst responsiveness: only 12% of its PRs get a review from someone other than the author within
7 days. Its trend and fast merges are mostly one maintainer's 2026 burst of self-merged PRs, which is a
risk this score doesn't capture. **networkx** ranks last mainly on throughput and backlog: merges take
10× longer (61 h median), and 60% of its open PRs have had no activity in 180+ days. However, networkx has the best
review coverage, with 71% of PRs reviewed within 7 days.

Scores are relative: with three repos, z-scores fall between about −1.15 and +1.15, so the ranking
compares these projects to each other and not an absolute standard. The ranking prints to the screen and
`logs/model.log`, and is written to the `health_scores` table in `packages.duckdb`.

## Task 6: Plots
All plots are saved to `plots/` by the `plot` task. Each repo has the same color in every plot
(numpy blue, networkx orange, statsmodels aqua).

### Dimension profile: `plots/dimension_profile.png`
![Dimension profile](plots/dimension_profile.png)

One panel per scored dimension plus the overall score. The repos are listed from healthiest to least healthy and labeled
with rank and score. numpy's bars are positive in every panel except Activity, so it wins by being consistently good,
not by one outstanding metric. statsmodels has the most uneven profile: the best Activity and Throughput but the worst
Responsiveness. Its second place leans on the 0.25 weight given to throughput. A heavier responsiveness weight
would shrink its lead over networkx. networkx is pulled down by Throughput and Backlog (both about −1), even though it does
better than statsmodels on Responsiveness.

### Monthly trends: `plots/monthly_trends.png`
![Monthly trends](plots/monthly_trends.png)

Six monthly metrics from `mart_repo_monthly`, January 2024 to November 2026 (the hollow dot is the partial current
month). numpy is steady and large: 100–300 PRs and 150–350 commits a month, merge ratio around 0.8–0.9, and merges
in under 10 hours. Its active PR authors rise from about 40 to over 80 in 2026, the clearest growth in the data.
networkx has steady volume, but its merge ratio drifts down from about 0.9 in 2024 to about 0.6 in 2026, and its merge
times are consistently the slowest. statsmodels is small and noisy until mid-2026. Then PRs opened and commits jump
sharply (up to about 900 commits a month), which is the maintainer burst flagged as an outlier in Task 4. Its first-review
and merge medians swing over several orders of magnitude because many months have only a handful of PRs.
The gaps in its review line are months where no PR got a non-author review.

### Review speed vs. merge ratio: `plots/review_vs_merge.png`
![Review vs merge](plots/review_vs_merge.png)

One dot per repo-month: x = median time to first review (log scale), y = merge ratio, size = active PR authors,
color = repo. numpy forms a cluster of large dots at fast review (about 3–30 h) and high merge ratio
(0.7–0.95): many contributors, with consistent fast and successful review. networkx is at similar review speeds but
lower, spread down to a merge ratio of about 0.35, so getting a quick first review there doesn't mean the PR gets merged.
statsmodels' small dots spread across four orders of magnitude of review time (1 h to over 9,000 h) while mostly keeping a
high merge ratio. Its PRs get merged whether or not anyone reviews them quickly, which matches its low
`pct_reviewed_within_7d`. Across the whole plot there is only a weak link between review speed and merge
ratio. Who contributes (size) separates the projects more than review speed does.

## Extended process

### API odometer (implemented)
Every GitHub request goes through one function, `get()` in `pipeline/github_api.py`, which increments a
module-level counter `ODOMETER = {"requests": 0}`. A dict is used instead of an int so other modules
that import it share the same object (`from x import n` would copy an int, and `+=` on it inside a
function needs `global`). At the end of `extract()` the total for the flow run is logged with the run mode:

```
API odometer: 6512 requests this run (full)          <- resumed full run
API odometer: 97 requests this run (incremental)     <- incremental run
```

The odometer counts requests made in this run only. A resumed run doesn't count pages already on disk,
because those are read from the landing files instead of being requested again. The interrupted run was killed before
it logged its odometer line, so the full-run total comes from the landing files: every page file is one request, and
`find data/raw -name 'page_*.json' | wc -l` = **8,174** = 1,662 (interrupted) + 6,512 (resumed).

| Run | Requests | Runtime |
|---|---|---|
| Full (interrupted + resumed) | 8,174 | ≈ 70 min (10.8 + 58.6) |
| Incremental | 97 | ≈ 1 min |

Most of the full-run cost is the reviews endpoint, which takes one request per PR created in the window
(about 7,960 of the 8,174 requests; the commit, PR, and release lists together took only about 213).

### Scheduled deployment (implemented)
`deploy.py` registers `mhx7tz-deployment` on the `uvasds-k8s-pool` work pool with a monthly schedule
(`Cron("0 0 28 * *", timezone="America/New_York")`, midnight on the 28th). The worker clones this private repo
at run time using `GitRepository` with the `mhx7tz-pat` Secret block as the credential. The block itself is
passed, not `.get()`, so the token is never stored in the deployment config. The flow reads the same block for
GitHub API calls. I triggered one run manually from the Prefect UI; the command and log are in
[DEPLOYMENTS.md](DEPLOYMENTS.md). Each pod starts with an empty disk, so a run on this pool is a full run.
Making it incremental would need `packages.duckdb` on persistent storage (e.g. a volume or S3).

### Concurrent fetching (implemented)
Extract is split into `prepare_extract` (resume vs. fresh, watermarks), `extract_repo` (one per repo), and
`finish_extract` (odometer). The flow maps `extract_repo` over the three repos with Prefect task mapping
(`extract_repo.map(REPOS, watermarks=unmapped(watermarks))`) on a `ThreadPoolTaskRunner`, so each repo is
fetched in its own thread with its own retries. Each repo writes only to its own `data/raw/<owner>__<repo>/`
folder, so resume works the same as before.

All threads share one token and one 5,000/hour quota, so the **shared limiter** lives in `get()`, which every request goes through:
- a `BoundedSemaphore(4)` caps how many requests are open at once,
- a shared `PAUSE` time: when any thread sees `X-RateLimit-Remaining < 50` or gets a 403/429, it sets the pause
  until the reset or `Retry-After` time, and every thread waits before its next request,
- a `Lock` protects the odometer and the pause time, so two threads updating them at once can't lose an update.

Incremental run, sequential vs. parallel:
| Extract | Requests | Extract wall time |
|---|---|---|
| Sequential (one repo after another) | 97 | 33.5 s |
| Parallel (3 repos, task mapping) | 94 | 17.0 s |

```
numpy/numpy reviews: 163 records across 40 PRs, 40 requests
Requests per repo: {'numpy/numpy': 44, 'statsmodels/statsmodels': 29, 'networkx/networkx': 21}
API odometer: 94 requests this run (incremental), extract wall time 17.0s with 3 repos in parallel
```
The per-repo counts add up to the odometer total, which confirms the locked counter. The speed-up is limited by
numpy, the largest repo; the other two finish while it is still fetching reviews.

### Not implemented
GraphQL ingestion was not attempted.
