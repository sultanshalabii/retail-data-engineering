import argparse
import json
import os

from pathlib import Path
from datetime import date, datetime, timezone

import pandas as pd

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


BASE_DIR = Path(__file__).resolve().parents[1]
LANDING_DIR = BASE_DIR / "data" / "landing"

load_dotenv(BASE_DIR / ".env")


# PostgreSQL connection

engine = create_engine(
    URL.create(
        "postgresql+psycopg2",
        username=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.getenv("POSTGRES_PORT", "5435")),
        database=os.getenv("POSTGRES_DB")
    )
)


# Write ingestion audit records

def write_audit(
    connection, manifest, started_at,
    status, loaded_counts, error_message=None
):

    for source in ["sales", "branches", "products"]:

        connection.execute(
            text("""
                INSERT INTO raw.load_audit (
                    run_id,
                    processing_date,
                    source_name,
                    source_count,
                    landing_count,
                    loaded_count,
                    status,
                    started_at,
                    completed_at,
                    error_message
                )
                VALUES (
                    :run_id,
                    :processing_date,
                    :source_name,
                    :source_count,
                    :landing_count,
                    :loaded_count,
                    :status,
                    :started_at,
                    :completed_at,
                    :error_message
                )
            """),
            {
                "run_id": manifest["run_id"],
                "processing_date": date.fromisoformat(
                    manifest["processing_date"]
                ),
                "source_name": source,
                "source_count": manifest["source_counts"][source],
                "landing_count": manifest["landing_counts"][source],
                "loaded_count": loaded_counts.get(source, 0),
                "status": status,
                "started_at": started_at,
                "completed_at": datetime.now(timezone.utc),
                "error_message": error_message
            }
        )


# Main loading function

def load_raw(processing_date, run_id=None, simulate_failure=False):

    processing_date = date.fromisoformat(processing_date)

    date_folder = LANDING_DIR / processing_date.isoformat()

    # Select the landing batch

    if run_id is None:

        manifests = list(date_folder.glob("*/manifest.json"))

        if len(manifests) != 1:
            raise ValueError(
                "Specify --run-id when there is not exactly one batch."
            )

        batch_folder = manifests[0].parent

    else:
        batch_folder = date_folder / run_id

    with open(
        batch_folder / "manifest.json",
        encoding="utf-8"
    ) as file:

        manifest = json.load(file)

    run_id = manifest["run_id"]

    if (
        manifest["processing_date"] != processing_date.isoformat()
        or run_id != batch_folder.name
        or manifest["status"] != "success"
    ):
        raise ValueError("Invalid landing batch manifest")

    started_at = datetime.now(timezone.utc)

    loaded_counts = {}

    print("=" * 55)
    print("POSTGRESQL RAW DATA LOADING")
    print("=" * 55)

    print(f"Run ID: {run_id}")
    print(f"Processing date: {processing_date}")

    try:

        # 1. Read original landing files

        sales = pd.read_csv(
            batch_folder / f"sales_{processing_date}.csv",
            dtype=str,
            keep_default_na=False
        )

        branches = pd.read_csv(
            batch_folder / "branches.csv",
            dtype=str,
            keep_default_na=False
        )

        with open(
            batch_folder / "products.json",
            encoding="utf-8"
        ) as file:

            products = pd.DataFrame(json.load(file))

        datasets = {
            "sales": sales,
            "branches": branches,
            "products": products
        }

        # 2. Validate counts and add metadata

        for source, df in datasets.items():

            expected_count = manifest["landing_counts"][source]

            if (
                len(df) != expected_count
                or expected_count != manifest["source_counts"][source]
            ):
                raise ValueError(f"Count mismatch for {source}")

            df["_run_id"] = run_id
            df["_ingested_at"] = started_at
            df["_source"] = manifest["sources"][source]
            df["_processing_date"] = processing_date

        # 3. Start database transaction

        with engine.begin() as connection:

            # Incremental sales loading:
            # Replace only the selected business date

            connection.execute(
                text("""
                    DELETE FROM raw.sales
                    WHERE _processing_date = :processing_date
                """),
                {"processing_date": processing_date}
            )

            # Full refresh of reference data

            connection.execute(
                text("DELETE FROM raw.branches")
            )

            connection.execute(
                text("DELETE FROM raw.products")
            )

            # 4. Load each dataset

            for source, df in datasets.items():

                if source == "sales" and simulate_failure:

                    # Insert part of the sales batch
                    df.iloc[:len(df) // 2].to_sql(
                        source,
                        connection,
                        schema="raw",
                        if_exists="append",
                        index=False,
                        chunksize=500
                    )

                    # Simulate interruption before commit
                    raise RuntimeError(
                        "Simulated ingestion failure"
                    )

                df.to_sql(
                    source,
                    connection,
                    schema="raw",
                    if_exists="append",
                    index=False,
                    chunksize=500
                )

                # 5. Verify loaded database records

                if source == "sales":

                    actual_count = connection.execute(
                        text("""
                            SELECT COUNT(*)
                            FROM raw.sales
                            WHERE _processing_date = :processing_date
                        """),
                        {"processing_date": processing_date}
                    ).scalar_one()

                else:

                    actual_count = connection.execute(
                        text(f"SELECT COUNT(*) FROM raw.{source}")
                    ).scalar_one()

                if actual_count != len(df):
                    raise ValueError(
                        f"Warehouse count mismatch for {source}"
                    )

                loaded_counts[source] = actual_count

            # 6. Record successful load

            write_audit(
                connection,
                manifest,
                started_at,
                "success",
                loaded_counts
            )

        # Transaction committed successfully

        print("\nLOADING RESULTS")
        print("-" * 55)

        for source in loaded_counts:

            print(
                f"raw.{source}: "
                f"source={manifest['source_counts'][source]}, "
                f"landing={manifest['landing_counts'][source]}, "
                f"loaded={loaded_counts[source]}"
            )

        print("\nTransaction: COMMITTED")
        print("Status: SUCCESS")

    except Exception as error:

        # Failed database transactions are rolled back.
        # Audit failure in a separate transaction.

        error_message = (
            "Simulated ingestion failure"
            if simulate_failure
            and str(error) == "Simulated ingestion failure"
            else type(error).__name__
        )

        with engine.begin() as connection:

            write_audit(
                connection,
                manifest,
                started_at,
                "failed",
                {},
                error_message
            )

        print("\nLoad failed.")
        print(f"Error: {error_message}")
        print("No batch changes committed.")
        print("Status: FAILED")

        raise SystemExit(1)


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--date",
        required=True,
        help="Business date in YYYY-MM-DD format"
    )

    parser.add_argument(
        "--run-id",
        required=False,
        help="Specific landing batch identifier"
    )

    parser.add_argument(
        "--simulate-failure",
        action="store_true",
        help="Simulate an interrupted ingestion"
    )

    args = parser.parse_args()

    load_raw(
        args.date,
        args.run_id,
        args.simulate_failure
    )