# everything that read or writes duckdb
import json, duckdb
from pathlib import Path
from datetime import datetime
from pipeline.config import RAW, DB, WINDOW_START, OVERLAP
from pipeline.github_api import load_page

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
            raise RuntimeError(f"Corrupt landing file: {path}")
        table, get_id, get_updated = TABLES[saved["endpoint"].split("/")[0]]
        for record in saved["data"]:
            rows[table].append((saved["repo"], get_id(record), get_updated(record),
                                saved["fetched_at"], str(path), json.dumps(record)))
    return rows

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