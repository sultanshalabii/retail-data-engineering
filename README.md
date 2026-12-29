# Retail Sales Data Engineering Pipeline

## Project Overview

This project implements a reproducible batch data engineering
pipeline for retail sales analytics using CSV files, a JSON HTTP
API, PostgreSQL, dbt, PySpark, Parquet and Apache Airflow.

The pipeline provides reliable analytical outputs, data quality
validation, transactional ingestion, failure recovery and data
governance controls.

## Business Questions

1. What are daily completed-sales revenue and units sold by branch?
2. Which product categories generate the highest completed-sales revenue?
3. How do order cancellation rates differ between branches?

## Pipeline Architecture

```text
Sales CSV + Branch CSV + Products HTTP API
                    |
              Python Extraction
                    |
              Landing Storage
                    |
         +----------+----------+
         |                     |
    PostgreSQL Raw        PySpark Bronze
         |                     |
      dbt Staging          PySpark Silver
         |                     |
 PostgreSQL Analytics      Gold Parquet
         |                     |
         +----------+----------+
                    |
           Automated Reconciliation
```

Apache Airflow orchestrates extraction, loading, transformation,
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

The core processing tools are version-pinned, although some
supporting container dependencies are not fully pinned.

## Project Structure

```text
retail-data-engineering/
|
|-- airflow/
|   `-- dags/
|       `-- retail_daily.py
|
|-- api/
|   `-- app.py
|
|-- data/
|   |-- source/
|   |-- landing/
|   |-- bronze/
|   |-- silver/
|   `-- gold/
|
|-- docker/
|   |-- airflow/
|   `-- api/
|
|-- retail_dbt/
|   |-- models/
|   |   |-- staging/
|   |   `-- analytics/
|   |-- macros/
|   |-- tests/
|   |-- dbt_project.yml
|   `-- profiles.yml
|
|-- scripts/
|   |-- generate_data.py
|   |-- validate_source_data.py
|   |-- extract_data.py
|   `-- load_raw.py
|
|-- spark/
|   |-- retail_spark.ipynb
|   |-- process_retail.py
|   `-- reconcile_gold.py
|
|-- sql/
|   |-- init.sql
|   `-- raw_tables.sql
|
|-- .env.example
|-- .gitignore
|-- docker-compose.yml
|-- requirements.txt
`-- README.md
```

The generated data directories are created locally and are not
tracked by Git.

## Prerequisites

- Python 3.11
- Docker Desktop with Docker Compose
- Git
- Sufficient available memory and storage for Docker and PySpark

Java, Airflow, PySpark and container-based dbt dependencies
are installed through the Airflow Docker image.

The following instructions use Windows PowerShell.

## Setup Instructions

### 1. Clone the repository

```powershell
git clone --branch feature/retail-pipeline https://github.com/sultanshalabii/retail-data-engineering.git
cd retail-data-engineering
```

### 2. Create a Python virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### 3. Configure environment variables

For a fresh installation, create a local environment file:

```powershell
Copy-Item .env.example .env
```

Configure the PostgreSQL database name, username, password,
host and port, pgAdmin credentials and Airflow password.

The project uses the following default connection settings:

| Setting | Value |
|---|---|
| PostgreSQL database | retail_warehouse |
| PostgreSQL username | retail_user |
| Host PostgreSQL address | 127.0.0.1 |
| Host PostgreSQL port | 5435 |
| Internal PostgreSQL address | postgres |
| Internal PostgreSQL port | 5432 |

Set appropriate local passwords in `.env`.

Airflow uses internal Docker network addresses for PostgreSQL
and the Product API.

Never commit `.env` or actual credentials.

### 4. Generate synthetic source data

```powershell
python scripts/generate_data.py
python scripts/validate_source_data.py
```

Create the remaining local data directories:

```powershell
New-Item -ItemType Directory -Force -Path data/landing,data/bronze,data/silver,data/gold
```

The generator uses a fixed random seed of 42 to support
reproducibility.

The dataset contains:

| Dataset | Records |
|---|---:|
| Sales transactions | 4,040 |
| Unique original sales lines | 4,000 |
| Branches | 5 |
| Products | 50 |
| Business dates | 4 |

Intentional data quality issues include duplicate records,
missing values, invalid reference identifiers, inconsistent
date formats, non-numeric quantities and invalid prices.

Synthetic customer information is included to demonstrate
data governance and minimization controls.

### 5. Start PostgreSQL and pgAdmin

Start Docker Desktop and execute:

```powershell
docker compose up -d postgres pgadmin
```

Verify that PostgreSQL is healthy:

```powershell
docker compose ps
```

The initialization script automatically creates the `raw`,
`staging` and `analytics` schemas when the database is first
initialized.

Create the raw tables and ingestion audit table:

```powershell
Get-Content -Raw sql/raw_tables.sql | docker exec -i retail_postgres psql -U retail_user -d retail_warehouse -v ON_ERROR_STOP=1
```

If the PostgreSQL username or database name has been changed
in `.env`, use those configured values instead.

### 6. Start Airflow and the Product API

```powershell
docker compose --profile airflow up -d --build airflow
```

The Airflow service depends on PostgreSQL and the Product API.
Docker Compose starts the required services and waits for
their health checks before starting Airflow.

Verify the running containers:

```powershell
docker compose --profile airflow ps
```

Open Airflow:

```text
http://localhost:8080
```

Log in using:

- Username: `admin`
- Password: the `AIRFLOW_PASSWORD` value configured in `.env`

The Product API is accessed internally by Airflow through:

```text
http://product_api:5000/api/products
```

### 7. Execute the Airflow pipeline

Open the `retail_daily` DAG and enable it.

The DAG is manually triggered using the `processing_date`
parameter.

Available source dates:

- 2026-12-01
- 2026-12-02
- 2026-12-03
- 2026-12-04

For a fresh warehouse, trigger the DAG separately for each
date, starting with 2026-12-01.

When triggering the DAG, set the processing date parameter
to the required business date.

Example:

```json
{
    "processing_date": "2026-12-01"
}
```

Wait for each run to complete successfully before triggering
the next business date.

The DAG contains six sequential tasks:

```text
extract_data
     |
  load_raw
     |
   dbt_run
     |
   dbt_test
     |
spark_process
     |
reconcile_gold
```

The extraction run ID and processing date are passed to the
raw loading task.

Spark selects committed landing batches using the ingestion
run IDs recorded in PostgreSQL.

If a quality test fails, the downstream Spark processing and
reconciliation tasks are prevented from running.

## PostgreSQL Warehouse

The pipeline uses three PostgreSQL schemas:

| Schema | Purpose |
|---|---|
| raw | Original ingested records and ingestion audit |
| staging | Cleaned and validated records |
| analytics | Aggregated business reporting tables |

### Analytical Tables

| Table | Grain |
|---|---|
| daily_branch_sales | Business date and branch |
| daily_category_sales | Business date and product category |
| daily_branch_cancellations | Business date and branch |
| daily_branch_category_sales | Business date, branch and category |

## PySpark and Parquet Processing

The PySpark pipeline processes committed landing data through
three storage layers:

- Bronze: original records and processing metadata.
- Silver: cleaned, deduplicated and validated records.
- Gold: completed-sales revenue aggregated by date, branch
  and product category.

Bronze sales data is partitioned by `_processing_date`.

Silver sales and Gold analytical outputs are partitioned by
`sale_date`.

The resulting sales and reporting directories contain four
date partitions after all source dates have been processed.

## Data Quality and Validation

The pipeline implements:

- Required-value validation.
- Duplicate removal.
- Data type correction.
- Reference identifier validation.
- Positive quantity and non-negative price validation.
- Accepted order status validation.
- Completed-sales revenue validation.
- Zero revenue for cancelled sales.

The dbt project contains 27 generic and custom data quality
tests.

### Run dbt Tests Manually

After loading data and building the dbt models, execute:

```powershell
docker compose --profile airflow exec -w /opt/airflow/retail/retail_dbt airflow dbt test --profiles-dir . --store-failures
```

### Run PySpark Manually

```powershell
docker compose --profile airflow exec airflow python /opt/airflow/retail/spark/process_retail.py
```

### Run PostgreSQL and Gold Reconciliation

```powershell
docker compose --profile airflow exec airflow python /opt/airflow/retail/spark/reconcile_gold.py
```

## Expected Results

After successfully processing all four business dates:

| Metric | Expected result |
|---|---:|
| Raw sales records | 4,040 |
| Unique raw sales lines | 4,000 |
| Original duplicate records | 40 |
| Cleaned sales records | 3,800 |
| Cleaned duplicate records | 0 |
| Gold reporting records | 100 |
| Passed dbt tests | 27 |
| PostgreSQL revenue | 1,360,968.43 |
| Gold revenue | 1,360,968.43 |
| Missing Gold keys | 0 |
| Unexpected Gold keys | 0 |
| Revenue mismatches | 0 |
| Revenue difference | 0.00 |

### Daily Revenue Reconciliation

| Business date | PostgreSQL revenue | Gold revenue |
|---|---:|---:|
| 2026-12-01 | 324,340.63 | 324,340.63 |
| 2026-12-02 | 344,494.96 | 344,494.96 |
| 2026-12-03 | 340,041.65 | 340,041.65 |
| 2026-12-04 | 352,091.19 | 352,091.19 |
| Total | 1,360,968.43 | 1,360,968.43 |

## Reliability and Failure Recovery

Sales ingestion uses a transactional date-based delete-and-reload
approach to prevent duplicates during reprocessing.

Branch and product reference tables are fully refreshed during
ingestion.

Ingestion audit records contain run IDs, source counts, loaded
counts, processing dates, statuses and error messages.

### Simulate an Ingestion Failure

This is an optional controlled experiment intended for the
local development environment.

First, ensure that 2026-12-01 has already been processed
successfully and avoid running the Airflow DAG concurrently.

Create a new extraction batch:

```powershell
docker compose --profile airflow exec airflow python /opt/airflow/retail/scripts/extract_data.py --date 2026-12-01
```

Copy the Run ID displayed in the extraction output.

Set it as a PowerShell variable, replacing the placeholder:

```powershell
$runId = "REPLACE_WITH_EXTRACTION_RUN_ID"
```

Simulate an ingestion failure:

```powershell
docker compose --profile airflow exec airflow python /opt/airflow/retail/scripts/load_raw.py --date 2026-12-01 --run-id $runId --simulate-failure
```

The expected result is a failed load with transaction rollback.
Previously committed sales records should remain unchanged.

### Recover the Failed Batch

Use the same run ID without the failure simulation option:

```powershell
docker compose --profile airflow exec airflow python /opt/airflow/retail/scripts/load_raw.py --date 2026-12-01 --run-id $runId
```

Rebuild and validate the downstream dbt models:

```powershell
docker compose --profile airflow exec -w /opt/airflow/retail/retail_dbt airflow dbt run --profiles-dir .
```

```powershell
docker compose --profile airflow exec -w /opt/airflow/retail/retail_dbt airflow dbt test --profiles-dir . --store-failures
```

After successful dbt testing, rebuild and reconcile the
Parquet outputs:

```powershell
docker compose --profile airflow exec airflow python /opt/airflow/retail/spark/process_retail.py
```

```powershell
docker compose --profile airflow exec airflow python /opt/airflow/retail/spark/reconcile_gold.py
```

For the tested dataset, the recovery should preserve record
counts, business keys and analytical revenue.

## Data Governance

The source sales dataset contains four sensitive customer fields:

- customer_id
- customer_name
- phone_number
- email

These fields are preserved in the original ingestion layers
but excluded from PostgreSQL Staging, PostgreSQL Analytics,
Silver Parquet and Gold Parquet.

Generated datasets and credentials are excluded from Git.

Role-based permissions are documented in the technical report
as proposed production controls. Separate restricted database
roles have not been implemented in the current development
environment.

## Known Limitations

- The pipeline is manually triggered.
- The development PostgreSQL account has elevated privileges.
- PostgreSQL analytical models are built before dbt tests run.
- Downstream analytical tables and Parquet outputs are fully
  rebuilt during processing.
- Historical branch and product reference changes are not
  managed using historical dimensions.
- Failure recovery has been tested using controlled scenarios
  rather than comprehensive infrastructure outages.

## Service Access

| Service | Address |
|---|---|
| PostgreSQL | localhost:5435 |
| pgAdmin | http://localhost:5050 |
| Airflow | http://localhost:8080 |
| JupyterLab (optional) | http://localhost:8890 |

For pgAdmin connections to the PostgreSQL container, use:

- Host name: `postgres`
- Port: `5432`
- Database: `retail_warehouse`
- Username: `retail_user`
- Password: the configured PostgreSQL password

## Optional JupyterLab Environment

The PySpark notebook can also be accessed using:

```powershell
docker compose --profile spark up -d spark
```

Open:

```text
http://localhost:8890
```

The notebook token, if required, can be obtained from the
Spark container logs.

```powershell
docker compose --profile spark logs spark
```

## Troubleshooting Parquet Permissions

If existing Parquet files created by JupyterLab cannot be
overwritten by the Airflow container, grant group access to
the generated Bronze, Silver and Gold directories.

```powershell
docker compose --profile airflow exec --user root airflow chgrp -R 0 /opt/airflow/retail/data/bronze /opt/airflow/retail/data/silver /opt/airflow/retail/data/gold
```

```powershell
docker compose --profile airflow exec --user root airflow chmod -R g+rwX /opt/airflow/retail/data/bronze /opt/airflow/retail/data/silver /opt/airflow/retail/data/gold
```

These commands are intended only for the generated data
directories in the local development environment.

## Reproducibility

The project uses Git version control to track implementation
changes.

The synthetic data generation script uses a fixed random seed,
and the dependency and container configuration files are
included in the repository.

Record the exact version used for a demonstration:

```powershell
git rev-parse HEAD
```

### Tested Implementation Milestones

| Commit | Description |
|---|---|
| dd9e09a | Reproducible synthetic data generation |
| a3a7f98 | Batch extraction and landing storage |
| 1074610 | Transactional raw ingestion and audit logging |
| c81d1f0 | dbt staging and analytical models |
| 6a8b60e | PySpark Bronze, Silver and Gold processing |
| d0eb14b | Airflow orchestration, dbt tests and reconciliation |
| 8611b43 | Bronze partitioning and partition verification |

Generated datasets, temporary files and credentials are
excluded from version control.

## Stop the Services

Stop the containers without deleting persistent volumes:

```powershell
docker compose --profile airflow --profile spark stop
```

Avoid deleting database volumes unless a complete environment
reset is intentionally required.

## Project Status

The batch data engineering pipeline, data quality tests,
orchestration, partitioned Parquet outputs, reconciliation and
controlled failure recovery have been implemented and validated.

The project is intended for academic demonstration using
synthetic retail data.