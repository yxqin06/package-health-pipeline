# put your prefect flow here
import shutil
import duckdb, pandas as pd
from prefect import flow, task, unmapped
from prefect.task_runners import ThreadPoolTaskRunner
import time
from pathlib import Path
from prefect_dbt import PrefectDbtRunner, PrefectDbtSettings
from pipeline.validate import check_completeness, flag_outliers, describe
from pipeline.model import score
from pipeline.plots import make_plots


from pipeline.config import REPOS, WINDOW_START, API, RAW, DB
from pipeline.github_api import fetch_endpoint, load_page, ODOMETER
from pipeline.db import TABLES, create_tables, read_rows, read_watermarks, since
from pipeline.tasklog import Tasklog

DBT_DIR = Path(__file__).parent

# -----------------TASK 1----------------------------------
# Extract is split into three tasks so the repos can be fetched in parallel with Prefect task mapping:
#   prepare_extract  -> decides resume vs. fresh, reads watermarks (runs once)
#   extract_repo     -> mapped over REPOS; each repo runs in its own thread with its own retries
#   finish_extract   -> logs the per-run API odometer once every repo is done
# All threads share one token, so the rate limiter in pipeline/github_api.get() is shared too.

@task
def prepare_extract():
    log = Tasklog("extract")
    watermarks = read_watermarks()
    if (RAW / "_LOADED").exists():
        shutil.rmtree(RAW)
        log.info("Found _LOADED: starting fresh from watermarks")
    else:
        log.info("No _LOADED: resuming from files on disk")
    log.info(f"Watermarks: {watermarks or 'none (first run, full window)'}")
    return watermarks


@task(retries=3, retry_delay_seconds=[30, 120, 600])
def extract_repo(repo, watermarks):
    log = Tasklog("extract")
    commits_since = since(watermarks, repo, "commits")
    pulls_since = since(watermarks, repo, "pull_requests")
    repo_reqs = 0

    # 1-3: the three list endpoints
    for endpoint, params, stop in [
        ("commits", {"since": commits_since, "per_page": 100}, None),
        ("pulls", {"state": "all", "sort": "updated", "direction": "desc", "per_page": 100},
                    lambda d: not d or d[-1]["updated_at"] < pulls_since),
        ("releases", {"per_page": 100}, None),
    ]:
        records, reqs = fetch_endpoint(repo, endpoint, f"{API}/repos/{repo}/{endpoint}", params, stop)
        repo_reqs += reqs
        log.info(f"{repo} {endpoint}: {records} records, {reqs} requests")

    # 4: reviews, one call per PR created in the window, read from PR pages
    pr_numbers = [pr["number"]
                  for f in sorted((RAW / repo.replace("/", "__") / "pulls").glob("page_*.json"))
                  for pr in load_page(f)["data"]
                  if pr["created_at"] >= WINDOW_START and pr["updated_at"] >= pulls_since]
    total, total_reqs = 0, 0
    for n in pr_numbers:
        records, reqs = fetch_endpoint(repo, f"reviews/{n}",
                                       f"{API}/repos/{repo}/pulls/{n}/reviews", {"per_page": 100})
        total += records
        total_reqs += reqs
    repo_reqs += total_reqs
    log.info(f"{repo} reviews: {total} records across {len(pr_numbers)} PRs, {total_reqs} requests")

    # self-check: make sure we have at least one record for each endpoint
    for endpoint in ["commits", "pulls", "releases"] + (["reviews"] if pr_numbers else []):
        folder = RAW / repo.replace("/", "__") / endpoint
        if not any(folder.rglob("page_*.json")):
            raise RuntimeError(f"No landing files for {repo} {endpoint}")
    return repo_reqs


@task
def finish_extract(watermarks, repo_requests, seconds):
    log = Tasklog("extract")
    mode = "incremental" if watermarks else "full"
    log.info(f"Requests per repo: {dict(zip(REPOS, repo_requests))}")
    log.info(f"API odometer: {ODOMETER['requests']} requests this run ({mode}), "
             f"extract wall time {seconds:.1f}s with {len(REPOS)} repos in parallel")

# -----------------TASK 2---------------------------
# LOAD
@task(retries=2, retry_delay_seconds=10)
def load():
    log = Tasklog("load")
    with duckdb.connect(DB) as con: # closes database when the block ends, even after error bc duckdb allows one writer at a time
        create_tables(con)
        for table, table_rows in read_rows().items():
            before = con.sql(f"SELECT count(*) FROM {table}").fetchall()[0][0]
            df = pd.DataFrame(table_rows,columns=["repo", "id", "updated_at", "fetched_at", "source_file", "payload"])
            con.execute(f"""
                INSERT OR REPLACE INTO {table}
                SELECT repo, id, updated_at::TIMESTAMP, fetched_at::TIMESTAMP, source_file, payload::JSON
                FROM df
                QUALIFY row_number() OVER (PARTITION by repo, id ORDER BY fetched_at DESC) = 1""") # the same PR can appear on 2 pages, if it gets updated while paginating, it moves up the sort order. qualify filters on result of window function (WHERE)

            after = con.sql(f"SELECT count(*) FROM {table}").fetchall()[0][0]
            log.info(f"{table}: {len(df)} records read, rows {before} -> {after}") # idempotency, second run should log rows N->N
        for table, _, _ in TABLES.values():
            endpoint = table.removeprefix("raw_")
            # _load_state updated after every table has loaded, _LOADED touched last.
            con.execute(f"""
                INSERT OR REPLACE INTO _load_state
                SELECT repo, '{endpoint}', max(updated_at), now() FROM {table} GROUP BY repo""")
    (RAW / "_LOADED").touch()

# -----------------TASK 3---------------------------
@task
def dbt_build():
    log = Tasklog("dbt_build")
    log.info("Running dbt build (models + tests)")
    runner = PrefectDbtRunner(
        settings=PrefectDbtSettings(project_dir=str(DBT_DIR), profiles_dir=str(DBT_DIR))
    )
    result = runner.invoke(["build"])  # raises if any model or test fails, so the flow fails
    log.info(f"dbt build finished, success={result.success}")
    return result

# -----------------TASK 4---------------------------
@task
def validate():
    log = Tasklog("validate")
    with duckdb.connect(DB) as con: 
        failures = check_completeness(con, log)
        flag_outliers(con, log)
        describe(con, log)
    if failures:
        for f in failures:
            log.error(f)
        raise RuntimeError(f"Validation failed: {len(failures)} problem(s)")
    log.info("All completeness checks passed")

# -----------------TASK 5-------------------------
@task
def model():
    log = Tasklog("model")
    with duckdb.connect(DB) as con:  # write connection: the ranking goes back into the database
        return score(con, log)

# -----------------TASK 6---------------------------
@task
def plot(ranking):
    log = Tasklog("plot")
    with duckdb.connect(DB) as con:
        make_plots(con, ranking, log)

# please give your main @flow a name identifiable with your computing ID, such as the example below
# this will help instructional staff find and review your logs in the prefect server.
@flow(name="mhx7tz-package-health-flow", task_runner=ThreadPoolTaskRunner(max_workers=len(REPOS)))
def package_health_flow():
    start = time.time()
    watermarks = prepare_extract()
    futures = extract_repo.map(REPOS, watermarks=unmapped(watermarks))  # one thread per repo
    repo_requests = [f.result() for f in futures]  # waits for all; raises (fails the flow) if any repo failed
    finish_extract(watermarks, repo_requests, time.time() - start)
    load()
    dbt_build()
    validate()
    ranking = model()
    plot(ranking)

if __name__ == "__main__":
    package_health_flow()
