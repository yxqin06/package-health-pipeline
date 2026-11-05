# Registers a monthly Prefect deployment of the flow on the class server.
# Run once with: python deploy.py
from prefect.blocks.system import Secret
from prefect.runner.storage import GitRepository
from prefect.schedules import Cron

from main import package_health_flow

GIT_URL = "https://github.com/yxqin06/package-health-pipeline.git"
WORK_POOL = "uvasds-k8s-pool"

# The worker pod starts from the stock Prefect image, so it installs the project's other dependencies at startup
EXTRA_PIP = "httpx==0.28.1 duckdb==2.0.0 pandas==3.1.0 matplotlib==3.11.2 dbt-core==1.12.6 dbt-duckdb==1.11.1 prefect-dbt==0.7.25"

if __name__ == "__main__":
    # runs midnight Eastern on the 28th of every month (incremental after the first run on a persistent volume;
    # a fresh pod has no packages.duckdb, so each scheduled run on this pool is a full run)
    package_health_flow.from_source(
        source=GitRepository(
            url=GIT_URL,
            branch="main",
            credentials={"access_token": Secret.load("mhx7tz-pat")},  # the block itself, not .get(): no token in the config
        ),
        entrypoint="main.py:package_health_flow",
    ).deploy(
        name="mhx7tz-deployment",
        work_pool_name=WORK_POOL,
        schedule=Cron("0 0 28 * *", timezone="America/New_York"),
        job_variables={
            "cpu_request": "2",
            "cpu_limit": "2",
            "memory_request": "2Gi",
            "memory_limit": "4Gi",
            "env": {"EXTRA_PIP_PACKAGES": EXTRA_PIP},
        },
    )
