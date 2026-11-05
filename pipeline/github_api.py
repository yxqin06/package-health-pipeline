# everything w landing files and talks to github
import os, json, time, httpx
from datetime import datetime, timezone
from prefect.blocks.system import Secret
from pipeline.config import RAW

ODOMETER = {"requests": 0}

# TASK 1 HELPERS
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
