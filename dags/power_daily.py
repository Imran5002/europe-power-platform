"""Daily refresh: download, clean, publish, model and test.

Each step is a command that can also be run by hand, so the DAG holds only order, timing and retry
policy. Every step is idempotent, which is what makes retries and re-runs of old dates safe.
"""
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

HOME = os.environ.get("POWER_HOME", "/opt/power")
PYTHON = os.environ.get("POWER_PYTHON", "/opt/venvs/power/bin/python")
DBT = os.environ.get("POWER_DBT", "/opt/venvs/dbt/bin/dbt")

with DAG(
    dag_id="power_daily",
    description="European day-ahead prices, generation and cross-border flows",
    schedule="0 6 * * *",
    start_date=datetime(2023, 1, 1),
    catchup=False,             # history comes from `python -m power backfill`, one file per year
    max_active_runs=1,         # the API limit is per IP and Delta merges should not overlap
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(hours=1),
    },
    tags=["energy"],
    doc_md=__doc__,
) as dag:

    def step(task_id: str, command: str, folder: str = "", **kw) -> BashOperator:
        return BashOperator(task_id=task_id, bash_command=command, cwd=os.path.join(HOME, folder),
                            append_env=True, env={"PYTHONPATH": f"{HOME}/src"}, **kw)

    # The run for day D loads the four days that end on D-1, picking up late corrections.
    extract = step("extract", f"{PYTHON} -m power extract --date {{{{ macros.ds_add(ds, -1) }}}}")
    transform = step("transform", f"{PYTHON} -m power transform")
    publish = step("publish", f"{PYTHON} -m power publish")
    # `dbt build` tests each model before building the ones that depend on it.
    dbt_build = step("dbt_build", f"{DBT} build --profiles-dir .", "dbt", retries=0)
    freshness = step("check_freshness", f"{DBT} source freshness --profiles-dir .", "dbt", retries=0)

    extract >> transform >> publish >> dbt_build >> freshness
