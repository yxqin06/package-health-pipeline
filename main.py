# put your prefect flow here
import os, json, time, httpx, pandas as pd, duckdb, logging, shutil
from pathlib import Path
from prefect import flow, task, get_run_logger
from prefect.blocks.system import Secret
from datetime import datetime, timezone, timedelta

REPOS = ["networkx/networkx"] # Set A: numpy, statsmodels, networkx. add the other 2 back in later
WINDOW_START = "2026-01-01T00:00:00Z" # switch back to 2024-01-01T00:00:00Z at the end
API = "https://api.github.com"
RAW = Path("data/raw")  # landing files
DB = "packages.duckdb"
OVERLAP = timedelta(days=3)
ODOMETER = {"requests": 0}


# TASK 1 HELPERS
def get_token():
    token = os.environ.get("GH_PAT") # .get returns None instead of crashing if missing
    if token:
        return token
    return Secret.load("mhx7tz-pat").get() # raises a clear error if the block doesn't either

# httpx client keeps its connection open between requests, faster than creating a new one in every call
client = httpx.Client(
    headers={
        "Authorization": f"Bearer {get_token()}", 
        "Accept": "application/vnd.github+json",
    },
    timeout=30,
)

class Tasklog:
    def __init__(self, name):
        self.prefect = get_run_logger()
        self.file = logging.getLogger(f"pipeline.{name}")
        if not self.file.handlers:  # retries rerun the task, don't add a second file handler
            Path("logs").mkdir(exist_ok=True)
            handler = logging.FileHandler(f"logs/{name}.log")
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
            self.file.addHandler(handler)
            self.file.setLevel(logging.INFO)
            self.file.propagate = False # keep these lines out of other loggers
    def info(self, msg):
        self.prefect.info(msg)
        self.file.info(msg)

    def warning(self, msg):
        self.prefect.warning(msg)
        self.file.warning(msg)

    def error(self, msg):
        self.prefect.error(msg)
        self.file.error(msg)
        

def get(url, params=None): # piece 1: 1 request + rate limit
    response = client.get(url, params=params)
    ODOMETER["requests"] += 1

    # secondary rate limit (403/429): github tells how long to wait
    if response.status_code in (403, 429):
        wait = int(response.headers.get("Retry-After", 60))
        time.sleep(wait)
        raise RuntimeError(f"Secondary rate limit on {url}; waited {wait}s") # Prefect retries

    response.raise_for_status() # 5xx/404 -> exception -> Prefect retries (5xx) or fails (404)

    # Primary rate limit: sleep before running out of requests
    remaining = int(response.headers["X-RateLimit-Remaining"])
    if remaining < 10:  # threshold so that other requests running at the same time and retries don't push over the limit
        reset = int(response.headers["X-RateLimit-Reset"])
        # +5s buffer for clock differences
        time.sleep(max(reset - time.time(), 0) + 5) # reset is an absolute time, and sleep needs a duration

    return response

def page_path(repo, endpoint, page): # landing files
    return RAW / repo.replace("/", "__") / endpoint / f"page_{page:04d}.json" # / joins path piece. 04d formats int as 4 digits, padded w 0s

def save_page(repo, endpoint, page, url, data, next_url):
    path = page_path(repo, endpoint, page)
    path.parent.mkdir(parents=True, exist_ok=True) # create the folder if it doesn't exist
    record = {
        "repo": repo,
        "endpoint": endpoint,
        "url": url,
        "page": page,
        "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "next_url": next_url,
        "data": data,
    }
    tmp = path.with_suffix(".json.tmp") # with_suffix swaps extension
    tmp.write_text(json.dumps(record))
    os.replace(tmp, path) # rename temp file to the real name

def load_page(path):
    try: # try to read and parse the file
        return json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return None # if either step fails return None

# pagination as a generator
# httpx parses the Link header into response.links, a dict of dicts as {"next": {"url": "...", "last": {...}}}
# `yield` makes this a generator, so the caller can get one page at a time and can break out of the loop early
# yielding the `next` URL matters for resuming because you can read the next URL from the last page and continue without spending a request
def fetch_endpoint(repo, endpoint, url, params=None, stop=None):
    page, requests_made, records = 1, 0, 0
    while url: # loop until next_url is None, no more pages
        saved = load_page(page_path(repo, endpoint, page))
        if saved:
            data, next_url = saved["data"], saved["next_url"]
        else:
            response = get(url, params=params)
            requests_made += 1
            data = response.json()
            next_url = response.links.get("next", {}).get("url")
            save_page(repo, endpoint, page, str(response.url), data, next_url) # str(response.url) is the full requested URL
        records += len(data)
        if stop and stop(data): # the first check skips this for endpoints that pass no stop function
            break
        url, params, page = next_url, None, page + 1
    return records, requests_made

# returns a dict, or {} on the very first run
def read_watermarks():
    if not Path(DB).exists():
        return {}
    with duckdb.connect(DB, read_only=True) as con: # task 1 can't change by accident if read only
        rows = con.sql("SELECT repo, endpoint, max_updated_at FROM _load_state").fetchall()
    return {(repo, endpoint): ts.strftime("%Y-%m-%dT%H:%M:%SZ") for repo, endpoint, ts in rows if ts} # if ts skips a NULL watermark

# overlap buffer - start a few days before the watermark. refetching records is okay bc Task 2 upserts
def since(watermarks, repo, endpoint):
    wm = watermarks.get((repo, endpoint))
    if wm is None:
        return WINDOW_START # first run for this repo/endpoint
    start = datetime.strptime(wm, "%Y-%m-%dT%H:%M:%SZ") - OVERLAP
    return max(start.strftime("%Y-%m-%dT%H:%M:%SZ"), WINDOW_START)   # never go before the window

# -----------------TASK 1----------------------------------
@task(retries=3, retry_delay_seconds=[30, 120, 600])
def extract():
    log = Tasklog("extract")
    watermarks = read_watermarks()
    mode = "incremental" if watermarks else "full" # to log the mode
    if (RAW / "_LOADED").exists():
        shutil.rmtree(RAW)
        log.info("Found _LOADED: starting fresh from watermakrs")
    else:
        log.info("No _LOADED: resuming from files on disk")
    log.info(f"Watermarks: {watermarks or 'none (first run, full window)'}")

    for repo in REPOS:
        commits_since = since(watermarks, repo, "commits")
        pulls_since = since(watermarks, repo, "pull_requests")

        # 1-3: the three list endpoints
        for endpoint, params, stop in [
            ("commits", {"since": commits_since, "per_page": 100}, None),
            ("pulls", {"state": "all", "sort": "updated", "direction": "desc", "per_page": 100},
                        lambda d: not d or d[-1]["updated_at"] < pulls_since),
            ("releases", {"per_page": 100}, None),
        ]:
            records, reqs = fetch_endpoint(repo, endpoint, f"{API}/repos/{repo}/{endpoint}", params, stop)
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
        log.info(f"{repo} reviews: {total} records across {len(pr_numbers)} PRs, {total_reqs} requests")

        # self-check: make sure we have at least one record for each endpoint
        for endpoint in ["commits", "pulls", "releases"] + (["reviews"] if pr_numbers else []):
            folder = RAW / repo.replace("/", "__") / endpoint
            if not any(folder.rglob("page_*.json")):
                raise RuntimeError(f"No landing files for {repo} {endpoint}")
    log.info(f"API odometer: {ODOMETER['requests']} requests this run ({mode})")
# -----------------TASK 2---------------------------

# MAPPING FROM ENDPOINT TO TABLE
# folder name -> (table, natural key, updated_at field)
# from readme natural keys: sha for commits, number for PRs, id for the rest
TABLES = {
    "commits": ("raw_commits",  lambda r: r["sha"], lambda r: r["commit"]["committer"]["date"]),
    "pulls":    ("raw_pull_requests", lambda r: str(r["number"]),   lambda r: r["updated_at"]),
    "reviews":  ("raw_pr_reviews",  lambda r: str(r["id"]), lambda r: r.get("submitted_at")),
    "releases": ("raw_releases",    lambda r: str(r["id"]), lambda r: r.get("published_at")),
}

# CREATE TABLES
def create_tables(con):
    for table, _, _ in TABLES.values(): # uses _ to ignore this part of the tuple
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {table} (
                repo VARCHAR, id VARCHAR, updated_at TIMESTAMP, fetched_at TIMESTAMP,
                source_file VARCHAR, payload JSON,
                PRIMARY KEY (repo, id))""")
        con.execute("""
            CREATE TABLE IF NOT EXISTS _load_state (
                repo VARCHAR, endpoint VARCHAR, max_updated_at TIMESTAMP, loaded_at TIMESTAMP,
                PRIMARY KEY (repo, endpoint))""")

# READ ROWS
def read_rows():
    rows = {table: [] for table, _, _ in TABLES.values()}
    for path in sorted(RAW.rglob("page_*.json")):
        saved = load_page(path)
        if saved is None:
            raise RuntimeError("fCorrupt landing file: {path}")
        table, get_id, get_updated = TABLES[saved["endpoint"].split("/")[0]]
        for record in saved["data"]:
            rows[table].append((saved["repo"], get_id(record), get_updated(record),
                                saved["fetched_at"], str(path), json.dumps(record)))
    return rows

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



# please give your main @flow a name identifiable with your computing ID, such as the example below
# this will help instructional staff find and review your logs in the prefect server.
@flow(name="mhx7tz-package-health-flow")
def package_health_flow():
    extract()
    load()
    # dbt_build(), validate(), model(), plot()

if __name__ == "__main__":
    package_health_flow()
