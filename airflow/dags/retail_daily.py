import re
import sys
import subprocess
from pathlib import Path
from datetime import date, timedelta

import pendulum

from airflow.sdk import dag, task, Param, get_current_context


BASE_DIR = Path("/opt/airflow/retail")
DBT_DIR = BASE_DIR / "retail_dbt"


# Execute pipeline commands and capture task logs

def run_command(command, cwd=BASE_DIR):

    result = subprocess.run(
        command,
        cwd=str(cwd),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True
    )

    print(result.stdout, flush=True)

    if result.returncode != 0:

        raise RuntimeError(
            f"Pipeline command failed with "
            f"exit code {result.returncode}"
        )

    return result.stdout


@dag(
    dag_id="retail_daily",
    description="Retail batch data engineering pipeline",
    start_date=pendulum.datetime(
        2026, 12, 1, tz="UTC"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "retail_data_engineering",
        "retries": 0
    },
    params={
        "processing_date": Param(
            "2026-12-01",
            type="string",
            format="date"
        )
    },
    tags=["retail", "postgresql", "dbt", "pyspark"]
)

def retail_daily_pipeline():

    # Task 1: Extract source data

    @task(
        retries=2,
        retry_delay=timedelta(seconds=15)
    )
    def extract_data():

        context = get_current_context()

        processing_date = date.fromisoformat(
            context["params"]["processing_date"]
        ).isoformat()

        output = run_command([
            sys.executable,
            "scripts/extract_data.py",
            "--date",
            processing_date
        ])

        match = re.search(
            r"Run ID:\s*([0-9a-f]{32})",
            output
        )

        if not match:

            raise ValueError(
                "Extraction run ID was not found"
            )

        return {
            "processing_date": processing_date,
            "run_id": match.group(1)
        }


    # Task 2: Load PostgreSQL raw tables

    @task
    def load_raw(batch):

        run_command([
            sys.executable,
            "scripts/load_raw.py",
            "--date",
            batch["processing_date"],
            "--run-id",
            batch["run_id"]
        ])


    # Task 3: Execute dbt transformations

    @task
    def dbt_run():

        run_command([
            "dbt",
            "run",
            "--profiles-dir",
            "."
        ], cwd=DBT_DIR)


    # Task 4: Execute data quality tests

    @task
    def dbt_test():

        run_command([
            "dbt",
            "test",
            "--profiles-dir",
            ".",
            "--store-failures"
        ], cwd=DBT_DIR)


    # Task 5: Process Bronze, Silver and Gold

    @task
    def spark_process():

        run_command([
            sys.executable,
            "spark/process_retail.py"
        ])


    # Task 6: Reconcile analytical outputs

    @task
    def reconcile_gold():

        run_command([
            sys.executable,
            "spark/reconcile_gold.py"
        ])


    # Define task dependencies

    batch = extract_data()

    loaded = load_raw(batch)

    loaded >> dbt_run() >> dbt_test() >> spark_process() >> reconcile_gold()


retail_daily_pipeline()