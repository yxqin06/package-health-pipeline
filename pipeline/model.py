# Task 5: composite health score from mart_health_inputs
import pandas as pd

# metric -> (dimension, direction). +1 = higher is healthier, -1 = lower is healthier
# Every metric is a share, median, ratio, or size-normalized slope, so big repos can't win on volume
METRICS = {
    "commit_trend_pct":             ("activity",        +1),  # trend: monthly commit slope/avg monthly commits
    "median_hours_to_first_review": ("responsiveness",  -1),
    "pct_reviewed_within_7d":       ("responsiveness",  +1),
    "merge_rate":                   ("throughput",      +1),
    "median_hours_to_merge":        ("throughput",      -1),
    "pct_open_stale":               ("backlog",         -1),
    "releases_per_year":            ("release_cadence", +1),
    "release_interval_cv":          ("release_cadence", -1),
}

# dimension weights (sum to 1); justify in the README
WEIGHTS = {
    "responsiveness":  0.25,
    "throughput":      0.25,
    "backlog":         0.20,
    "activity":        0.15,
    "release_cadence": 0.15,
}


def score(con, log):
    inputs = con.sql(f"SELECT repo, {', '.join(METRICS)} FROM mart_health_inputs").df().set_index("repo")
    log.info("Health inputs:\n" + inputs.round(3).to_string())

    # 1. standardize: z-score across repos, flipped so that higher z = healthier
    z = pd.DataFrame(index=inputs.index)
    for metric, (_, direction) in METRICS.items():
        col = inputs[metric].astype(float)
        sd = col.std()
        z[metric] = 0.0 if not sd or pd.isna(sd) else direction * (col - col.mean()) / sd
    z = z.fillna(0.0)  # a missing metric counts as average, not best or worst

    # 2. dimension subscore = mean z of its metrics; 3. weighted sum = score
    result = pd.DataFrame(index=z.index)
    for dim in WEIGHTS:
        result[dim] = z[[m for m, (d, _) in METRICS.items() if d == dim]].mean(axis=1)
    result["score"] = sum(result[dim] * w for dim, w in WEIGHTS.items())
    result["rank"] = result["score"].rank(ascending=False, method="min").astype(int)
    result = result.sort_values("rank").reset_index().round(3)
    result = result[["rank", "repo", "score", *WEIGHTS]]

    log.info("Health ranking (z-score subscores, 0 = average of the three repos):\n"
             + result.to_string(index=False))
    con.execute("CREATE OR REPLACE TABLE health_scores AS SELECT *, now() AS scored_at FROM result")
    log.info(f"Wrote {len(result)} rows to health_scores")
    return result
