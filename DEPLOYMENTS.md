# Prefect Deployments

## My deployment (mhx7tz)
Command: `python deploy.py` (script in `deploy.py`; equivalent to
`prefect deploy ./main.py:package_health_flow --name mhx7tz-deployment --pool uvasds-k8s-pool`)

Registered deployment (`prefect deployment inspect`):
```
name: mhx7tz-deployment   flow: mhx7tz-package-health-flow   work pool: uvasds-k8s-pool
schedule: Cron "0 0 28 * *" (America/New_York)
job_variables: {'cpu_limit': '2', 'cpu_request': '2', 'memory_limit': '4Gi', 'memory_request': '2Gi'}
upcoming scheduled runs: 2026-11-28, 2026-12-28, 2027-01-28 (00:00 ET)
```

**Run history (all manual runs triggered from the Prefect UI on 2026-11-04):**

1. First manual run. The worker cloned the private repo with the `mhx7tz-pat` Secret, then failed at startup.
   That version of the deployment set `EXTRA_PIP_PACKAGES` with pinned versions, and the class image already
   ships dbt in a read-only site-packages:
   ```
   Using Python 3.12.15 environment at: /usr/local
   Resolved 149 packages in 1.35s
   Prepared 1 package in 169ms
   error: failed to remove file `/usr/local/lib/python3.12/site-packages/dbt/__init__.py`: Read-only file system (os error 30)
   ```
   Fix: removed `EXTRA_PIP_PACKAGES` so `job_variables` match the values above, and re-ran `python deploy.py`.

2. Manual run `aromatic-civet` (created 23:37 ET after the redeploy). It waited in state **Late** at first because
   the work pool was at its concurrency limit (10) with other students' runs, then started at 23:52.
   The clone with the Secret block succeeded, and the flow is extracting:
   ```
   11:52:38 PM  Worker 'KubernetesWorker 59b8229a-...' submitting flow run '30114418-0095-45e9-b631-7e318d81b102'
   11:52:39 PM  Creating Kubernetes job...
   11:52:39 PM  Kubernetes job 'aromatic-civet-nmgv5' created in namespace 'uvasds-services'
   11:52:39 PM  Flow run 'aromatic-civet' submitted to infrastructure
   11:52:43 PM  Running 1 deployment pull step(s)
   11:52:43 PM  Executing deployment step: git_clone
   11:52:44 PM  Deployment step 'git_clone' completed successfully
   11:52:44 PM  All deployment steps completed successfully
   11:52:49 PM  Beginning flow run 'aromatic-civet' for flow 'mhx7tz-package-health-flow'
   11:52:49 PM  No _LOADED: resuming from files on disk
   11:52:49 PM  Watermarks: none (first run, full window)
   11:53:15 PM  numpy/numpy commits: 7744 records, 78 requests
   11:54:07 PM  numpy/numpy pulls: 5900 records, 59 requests
   11:54:07 PM  numpy/numpy releases: 149 records, 2 requests
   ```
   A fresh pod has no `packages.duckdb` or `data/raw/`, so this is a full run (≈ 70 min locally).

   
All previous in-class examples of Prefect flows have run (executed) on student laptops, while their logging and output has been visible through the SDS Prefect server https://sds-prefect.pods.uvarc.io/.

However, an advanced feature of Prefect is that it can run scheduled or "detached" flows on the server itself. 

Here's how to set that up and enable it:

## Blocks / Secrets

1. Keep your entire flow script and all related files in a single repository. You will need the repo URL as part of the deployment.
2. Any private ENV variables your script depends on (such as your `GH_PAT`) must first be published to the Prefect Server as "Blocks" (i.e. a feature that can store secret variables you can call within your code).
   1. Go to https://sds-prefect.pods.uvarc.io/v2/blocks
   2. Select "+ New storage block"
   3. Select "Secret" (a generic secret), then "Create"
   4. Give the block a unique **name**, using your computing ID, such as `nem2p-pat` (lowercase letters, numbers, and dashes only). The value should be of the "password" type and contain the actual value of your PAT.
   5. Click "Save".
3. To use a Prefect Block within your flow, use this syntax:

    ```
    from prefect.blocks.system import Secret

    my_secret = Secret.load("nem2p-pat")

    # Access the stored secret in a reusable object
    secret = my_secret.get()
    ```

## Deployments

See the [reference example](https://gist.github.com/nmagee/177f916afefbc7ae5bcfa7e213ca5dd9) for all details and setup, but the crux is found in the `__main__` handler at the bottom:

```
if __name__ == "__main__":
    # runs midnight Eastern on the 28th of every month
    <flow_function_name>.from_source(
        source=GIT_URL,
        entrypoint="main.py:<flow_function_name>",
    ).deploy(
        name="package-health",
        work_pool_name=WORK_POOL,
        schedule=Cron("0 0 28 * *", timezone="America/New_York"),
        job_variables={
            "cpu_request": "2",
            "cpu_limit": "2",
            "memory_request": "2Gi",
            "memory_limit": "4Gi",
        },
    )
```

In the reference example a GitHub Gist repository was used, but any normal GitHub repo will work, using the `https://` prefix with the `.git` suffix.

### Private repositories

If your repo is private, the Prefect worker needs your PAT to clone it. A PAT with no scopes can only read public repositories, so generate a new one that can also read private repositories, and store it in your Secret block in place of the old one:

1. Go to GitHub → Settings → Developer settings → Personal access tokens → **Tokens (classic)** → "Generate new token (classic)".
2. Set an expiration that lasts past the end of the semester (60 days).
3. Check the **`repo`** scope. No other scopes are needed.
4. Copy the token and update the value of your Secret block (e.g. `nem2p-pat`).

A fine-grained token also works if you prefer narrower access: grant it access to your project repository with **Contents: Read-only** permission.

Instead of passing `GIT_URL` as a plain string, wrap it in a `GitRepository` object and pass your Secret block as the credential:

```
from prefect.blocks.system import Secret
from prefect.runner.storage import GitRepository

# be sure to use your PAT block below
if __name__ == "__main__":
    <flow_function_name>.from_source(
        source=GitRepository(
            url=GIT_URL,
            branch="main",
            credentials={"access_token": Secret.load("nem2p-pat")},
        ),
        entrypoint="main.py:<flow_function_name>",
    ).deploy(
        ...  # same deploy() arguments as above
    )
```

Pass the loaded `Secret` block itself, not `Secret.load(...).get()`. The deployment then stores only a reference to the block, and the worker fetches the token at run time, so the PAT is never written into the deployment's configuration.

The entrypoint should be the filename+primary flow function name, like this:

    main.py:package_health_flow

Keep the following values as written above:

- `WORK_POOL = "uvasds-k8s-pool"`
- `job_variables` and its values

To publish your deployment once written (and the entire code including your GIT_URL is correct and its content up-to-date), run this command from your project, pointing at the flow's entrypoint:

    prefect deploy ./main.py:<flow_function_name> \
        --name nem2p-deployment \
        --pool uvasds-k8s-pool

## Test your deployment

You should see your deployment listed in https://sds-prefect.pods.uvarc.io/v2/deployments

Select it to see details and any previous runs. Use the blue "Run" button in the upper-right to trigger a run, which you can then follow like any other run.

**For this project, trigger your deployment manually once.** The first scheduled run may not fall before the due date, so a manual run from the "Run" button is what you submit. Copy its log into `DEPLOYMENTS.md` along with your deployment command.

See the [NYC-Taxi-Monthly](https://sds-prefect.pods.uvarc.io/v2/deployments/deployment/987975de-1d75-48d3-810e-251d9e077b16?tab=Runs) sample deployment and try running it for yourself.

The savvy BSDS student will recognize that some outputs such as plots will not be available since they are built into the remote environment executing the code. This is okay ;^)

(In production the plots would be copied off to remote storage like S3, etc.)

