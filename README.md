# Retail Sales Data Engineering Pipeline

## Project Overview

This project implements a batch data engineering pipeline for
retail sales analytics using CSV files, a JSON HTTP API,
PostgreSQL, dbt, PySpark and Apache Airflow.

## Business Questions

1. What are daily completed-sales revenue and units sold by branch?
2. Which product categories generate the highest completed-sales revenue?
3. How do order cancellation rates differ between branches?

## Pipeline Architecture

Source CSV and HTTP API
→ Landing
→ PostgreSQL Raw
→ dbt Staging
→ PostgreSQL Analytics

Landing
→ PySpark Bronze
→ Silver
→ Gold Parquet

Apache Airflow orchestrates ingestion, transformation,
testing, Spark processing and reconciliation.

## Technologies and Dependencies

| Technology | Version |
|---|---|
| Python (host) | 3.11.9 |
| PostgreSQL | 16 |
| pgAdmin | 9 |
| dbt Core | 1.12.7 |
| dbt PostgreSQL adapter | 1.11.0 |
| PySpark | 4.2.0 |
| Apache Airflow | 3.4.0 |
| Java | 17 |
| Flask | 3.1.3 |

Host Python dependencies are recorded in `requirements.txt`.

Airflow and API container dependencies are configured in
`docker/airflow/Dockerfile` and `docker/api/`.

## Project Structure

- `api/` - Product reference HTTP API.
- `airflow/dags/` - Airflow orchestration DAG.
- `data/` - Source, landing, Bronze, Silver and Gold datasets.
- `docker/` - Airflow and API Docker image configurations.
- `docs/` - Project documentation and implementation evidence.
- `retail_dbt/` - dbt models, configuration and tests.
- `scripts/` - Data generation, extraction and ingestion scripts.
- `spark/` - PySpark notebook, processing and reconciliation scripts.
- `sql/` - PostgreSQL initialization and raw table definitions.

## Setup Instructions

### 1. Clone the repository

```powershell
git clone --branch feature/retail-pipeline https://github.com/sultanshalabii/retail-data-engineering.git
cd retail-data-engineering
```

### 2. Install Python dependencies

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### 3. Configure environment variables

For a fresh installation, copy `.env.example` to `.env`.

```powershell
Copy-Item .env.example .env
```

Configure the PostgreSQL database name, username, password,
host and port, pgAdmin credentials and Airflow password.

Use localhost and port 5435 for host database connections.
Airflow uses postgres:5432 through the Docker network.

Never commit `.env` or actual credentials.

### 4. Generate the synthetic source data

```powershell
python scripts/generate_data.py
python scripts/validate_source_data.py
```

The dataset contains 4,040 sales records across four business
dates, five branches and 50 products. Intentional data quality
issues are included to demonstrate transformation and testing.

### 5. Start PostgreSQL and initialize raw tables

Open Docker Desktop, then run:

```powershell
docker compose up -d
```

```powershell
Get-Content -Raw sql/raw_tables.sql | docker exec -i retail_postgres psql -U retail_user -d retail_warehouse -v ON_ERROR_STOP=1
```

Use the configured database and username if different from
the project defaults.

### 6. Start Airflow and the product API

```powershell
docker compose --profile airflow up -d --build airflow
```

Access Airflow at http://localhost:8080.

Log in as admin using the password configured in `.env`.

### 7. Execute the pipeline

Open the `retail_daily` DAG and enable it.

Trigger the DAG with the required processing date.

Available source dates:

- 2026-12-01
- 2026-12-02
- 2026-12-03
- 2026-12-04

For a fresh warehouse, process all four dates individually.

The DAG has six tasks:

1. `extract_data`
2. `load_raw`
3. `dbt_run`
4. `dbt_test`
5. `spark_process`
6. `reconcile_gold`

Spark rebuilds the Parquet outputs using committed landing batches.

## Validation and Reliability

The pipeline implements:

- Date-based transactional loading.
- Ingestion audit logging and run identifiers.
- Duplicate and missing-key verification.
- Transaction rollback and recovery from landing files.
- dbt generic and custom data quality tests.
- PostgreSQL and Gold Parquet reconciliation.

After processing all four dates, the expected results are:

| Metric | Expected result |
|---|---:|
| Raw sales records | 4,040 |
| Cleaned sales records | 3,800 |
| Gold reporting records | 100 |
| Completed-sales revenue | 1,360,968.43 |

## Failure Recovery

The ingestion script supports controlled failure simulation:

```powershell
python scripts/load_raw.py --date 2026-12-01 --run-id RUN_ID --simulate-failure
```

Recover the failed batch by executing the same command
without `--simulate-failure`.

## Service Access

| Service | Address |
|---|---|
| PostgreSQL | localhost:5435 |
| pgAdmin | http://localhost:5050 |
| Airflow | http://localhost:8080 |
| JupyterLab | http://localhost:8890 |

JupyterLab is optional and can be started with:

```powershell
docker compose --profile spark up -d spark
```

If existing Parquet files created by Jupyter cannot be
overwritten by Airflow, grant group access to the generated
Bronze, Silver and Gold directories:

```powershell
docker compose --profile airflow exec --user root airflow chgrp -R 0 /opt/airflow/retail/data/bronze /opt/airflow/retail/data/silver /opt/airflow/retail/data/gold

docker compose --profile airflow exec --user root airflow chmod -R g+rwX /opt/airflow/retail/data/bronze /opt/airflow/retail/data/silver /opt/airflow/retail/data/gold
```

## Reproducibility

Record the Git commit associated with each demonstration:

```powershell
git log -1 --oneline
```

Generated datasets, temporary files and credentials are
excluded from version control.

Stop the services without deleting persistent volumes:

```powershell
docker compose --profile airflow --profile spark stop
```

## Project Status

Batch ingestion, dbt transformations, PySpark processing,
failure recovery and data quality tests have been implemented.