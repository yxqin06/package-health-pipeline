# Open Source Package Health Pipeline
Ashley Qin (mhx7tz) · Package set A: numpy/numpy, networkx/networkx, statsmodels/statsmodels

## Setup
1. `python -m venv .venv && source .venv/bin/activate`
2. `pip install -r requirements.txt`
3. GitHub token: `export GH_PAT=<your token>`, or store it in the Prefect Secret block `mhx7tz-pat`.
   The code checks `GH_PAT` first, then the block. The token is never written to the repo.
4. `prefect profile use uvasds` (to log to https://sds-prefect.pods.uvarc.io)

## Run
```
python main.py
```
Expected runtime: **<real time from `time`>** for a full run (Jan 2024 to now, 3 repos),
**<time>** for an incremental run. Most of the full run is review calls (one per PR).
<Note any rate-limit sleeps you saw.>

## Project structure
```
package-health-pipeline/
├── main.py            # Prefect @tasks and @flow only
├── pipeline/
│   ├── config.py      # repos, window start, paths, overlap
│   ├── github_api.py  # HTTP client, rate limits, pagination, landing files
│   ├── db.py          # DuckDB tables, reading landing files, watermarks
│   └── tasklog.py     # logs to the Prefect logger and logs/<task>.log
├── models/            # dbt models
├── tests/             # dbt singular tests
└── plots/
```

## Task 1: Extract
**Landing layout:** `data/raw/<owner>__<repo>/<endpoint>/page_NNNN.json`; reviews go under
`reviews/<pr_number>/page_NNNN.json`. Each file holds the request metadata
(repo, endpoint, url, page, fetched_at, next_url) plus the unmodified response body in `data`.

**Design choices** (in your own words):
- Why `next_url` is stored in each file: <...>
- How a half-written file is avoided (temp file + `os.replace`): <...>
- PR stop rule (`sort=updated&direction=desc`, stop once the page passes the watermark): <...>
- Reviews: which PRs get a reviews call, and why: <...>
- Releases are fetched in full because: <...>
- Rate limits (primary and secondary): <...>

**Record counts (full run):**
| repo | commits | pulls | reviews | releases |
|---|---|---|---|---|
| numpy/numpy | | | | |
| networkx/networkx | | | | |
| statsmodels/statsmodels | | | | |

### Resumability evidence
Interrupted run (Ctrl-C during <...>):
```
<last lines before Ctrl-C>
time python main.py 2>&1 | tee run1_interrupted.log

21:31:38.135 | INFO    | Flow run 'certain-manul' - Beginning flow run 'certain-manul' for flow 'mhx7tz-package-health-flow'
21:31:38.144 | INFO    | Flow run 'certain-manul' - View at https://sds-prefect.pods.uvarc.io/runs/flow-run/e7e22034-97d4-407f-bbec-23ef84ec2e27
21:31:38.161 | INFO    | Task run 'extract-3af' - No _LOADED: resuming from files on disk
21:31:38.163 | INFO    | Task run 'extract-3af' - Watermarks: none (first run, full window)
21:32:06.107 | INFO    | Task run 'extract-3af' - numpy/numpy commits: 7744 records, 78 requests
21:33:03.364 | INFO    | Task run 'extract-3af' - numpy/numpy pulls: 5900 records, 59 requests
21:33:04.906 | INFO    | Task run 'extract-3af' - numpy/numpy releases: 149 records, 2 requests
^C
python main.py 2>&1  8.16s user 1.59s system 1% cpu 10:47.09 total
tee run1_interrupted.log  0.00s user 0.00s system 0% cpu 10:46.00 total

```
Resumed run:
```
time python main.py 2>&1 | tee run2_resumed.log

21:42:30.113 | INFO    | Flow run 'simple-taipan' - Beginning flow run 'simple-taipan' for flow 'mhx7tz-package-health-flow'
21:42:30.122 | INFO    | Flow run 'simple-taipan' - View at https://sds-prefect.pods.uvarc.io/runs/flow-run/c5bb0e3d-0a27-4e5d-9486-851cb86b1caa
21:42:30.138 | INFO    | Task run 'extract-f29' - No _LOADED: resuming from files on disk
21:42:30.139 | INFO    | Task run 'extract-f29' - Watermarks: none (first run, full window)
21:42:30.356 | INFO    | Task run 'extract-f29' - numpy/numpy commits: 7744 records, 0 requests
21:42:30.915 | INFO    | Task run 'extract-f29' - numpy/numpy pulls: 5900 records, 0 requests
21:42:30.931 | INFO    | Task run 'extract-f29' - numpy/numpy releases: 149 records, 0 requests
```

## Task 2: Load
Tables `raw_commits`, `raw_pull_requests`, `raw_pr_reviews`, `raw_releases` each have
`PRIMARY KEY (repo, id)` and are loaded with `INSERT OR REPLACE`; within a batch only the newest `fetched_at` per id is kept.
`_load_state` is updated only after every table loads, and then `data/raw/_LOADED` is created.

**Watermarks / overlap:** <how `since` is computed: watermark minus 3 days, never before WINDOW_START; why the overlap is safe>

### Idempotency evidence
```
<rows 0 -> N lines>
<rows N -> N lines from rerunning load on the same files>
```

### Full vs. incremental request counts (API odometer)
| run | requests |
|---|---|
| full (interrupted + resumed) | |
| incremental | |
```
<the two odometer log lines + the Watermarks line from the incremental run>
```

## Task 3: dbt models
<model list, bot rule, how open PRs are handled in medians, test results>

## Task 4: Validation / descriptive statistics
<per-repo median & p90 time to first review / merge, commits/week, releases/year>

## Task 5: Health score
<dimensions, weights, ranking table>

## Task 6: Plots
<each plot + a one-paragraph interpretation>

## Extended items
- API odometer: total requests per flow run is logged at the end of extract (see above).
- <deployment, if done>
