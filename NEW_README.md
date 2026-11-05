## IDEMPOTENCY EVIDENCE
2026-11-03 23:43:07,085 INFO raw_commits: 252 records read, rows 0 -> 252
2026-11-03 23:43:07,213 INFO raw_pull_requests: 600 records read, rows 0 -> 600
2026-11-03 23:43:07,265 INFO raw_pr_reviews: 1038 records read, rows 0 -> 1038
2026-11-03 23:43:07,290 INFO raw_releases: 67 records read, rows 0 -> 67
2026-11-03 23:43:20,451 INFO raw_commits: 252 records read, rows 252 -> 252
2026-11-03 23:43:20,537 INFO raw_pull_requests: 600 records read, rows 600 -> 600
2026-11-03 23:43:20,578 INFO raw_pr_reviews: 1038 records read, rows 1038 -> 1038
2026-11-03 23:43:20,604 INFO raw_releases: 67 records read, rows 67 -> 67


"next_url": next_url,
If you commented it out because the README's landing format doesn't list it: the README describes the file as "the request metadata and the unmodified response body". An extra metadata field is allowed, as long as data stays unmodified. Note this choice in your README.

package-health-pipeline/
├── main.py                 ← @tasks + @flow only
├── pipeline/
│   ├── __init__.py         ← empty file; marks the folder as importable
│   ├── config.py           ← constants
│   ├── tasklog.py          ← Tasklog
│   ├── github_api.py       ← everything that talks to GitHub or writes landing files
│   └── db.py               ← everything that reads or writes DuckDB
├── models/  tests/  plots/

