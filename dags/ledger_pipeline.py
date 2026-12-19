"""
ledger_pipeline: extract (Postgres -> Parquet) -> load (Parquet -> Snowflake RAW) -> dbt build.

- Runs manually (schedule=None). The DAG run date (ds) is used as the partition date
  for both extract and load tasks.
- The load task is idempotent: rerunning the same date replaces its partition.
"""

from datetime import timedelta
from pathlib import Path
import os

import pendulum
from dotenv import dotenv_values

from airflow import DAG

try:
    # Airflow 2.x
    from airflow.operators.bash import BashOperator
except ImportError:
    # Airflow 3.x (providers.standard)
    from airflow.providers.standard.operators.bash import BashOperator


PROJECT_DIR = Path(
    os.environ.get("LEDGER_PROJECT_DIR", Path(__file__).resolve().parents[1])
)
DBT_DIR = PROJECT_DIR / "src" / "ledger_dbt"

# Load environment variables from .env and pass them to the tasks.
ENV = {
    key: value
    for key, value in dotenv_values(PROJECT_DIR / ".env").items()
    if value is not None
}

default_args = {
    "owner": "zeyad",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="ledger_pipeline",
    description="Postgres -> Parquet -> Snowflake RAW -> dbt build",
    start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Cairo"),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["ledger", "dbt"],
) as dag:

    extract = BashOperator(
        task_id="extract",
        bash_command=(
            f"cd '{PROJECT_DIR}' && "
            "uv run python -m src.extract.extract --extract-date {{ ds }}"
        ),
        env=ENV,
        append_env=True,
    )

    load = BashOperator(
        task_id="load",
        bash_command=(
            f"cd '{PROJECT_DIR}' && "
            "uv run python -m src.extract.load --extract-date {{ ds }}"
        ),
        env=ENV,
        append_env=True,
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=(
            f"cd '{DBT_DIR}' && "
            f"uv run --project '{PROJECT_DIR}' dbt deps --profiles-dir ."
        ),
        env=ENV,
        append_env=True,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd '{DBT_DIR}' && "
            f"uv run --project '{PROJECT_DIR}' dbt build --profiles-dir ."
        ),
        env=ENV,
        append_env=True,
    )

    # Define task execution order.
    extract >> load >> dbt_deps >> dbt_build
