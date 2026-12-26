import argparse
import csv
import json
import os
import shutil

from pathlib import Path
from datetime import date, datetime, timezone
from uuid import uuid4
from tempfile import TemporaryDirectory

import requests


BASE_DIR = Path(__file__).resolve().parents[1]

SOURCE_DIR = BASE_DIR / "data" / "source"
LANDING_DIR = BASE_DIR / "data" / "landing"

PRODUCT_API_URL = os.getenv(
    "PRODUCT_API_URL",
    "http://127.0.0.1:5000/api/products"
)


def count_csv_rows(file_path):

    with open(
        file_path,
        encoding="utf-8-sig",
        newline=""
    ) as file:

        return sum(1 for _ in csv.DictReader(file))


def extract_data(processing_date):

    run_id = uuid4().hex
    started_at = datetime.now(timezone.utc).isoformat()

    sales_file = (
        SOURCE_DIR / "sales" /
        f"sales_{processing_date}.csv"
    )

    branches_file = (
        SOURCE_DIR / "reference" / "branches.csv"
    )

    date_folder = LANDING_DIR / processing_date
    date_folder.mkdir(parents=True, exist_ok=True)

    run_folder = date_folder / run_id

    print("=" * 55)
    print("RETAIL DATA EXTRACTION")
    print("=" * 55)

    print(f"Run ID: {run_id}")
    print(f"Processing date: {processing_date}")

    # 1. Retrieve product information from HTTP API

    response = requests.get(
        PRODUCT_API_URL,
        timeout=15
    )

    response.raise_for_status()

    products = response.json()

    if not isinstance(products, list):
        raise ValueError("Expected a JSON list of products")

    print(f"API HTTP status: {response.status_code}")

    # 2. Create temporary landing directory

    with TemporaryDirectory(dir=date_folder) as temp:

        batch_folder = Path(temp) / run_id
        batch_folder.mkdir()

        # 3. Copy original CSV files

        sales_landing = batch_folder / sales_file.name
        branches_landing = batch_folder / "branches.csv"

        shutil.copy2(sales_file, sales_landing)
        shutil.copy2(branches_file, branches_landing)

        # 4. Preserve original API response

        products_landing = batch_folder / "products.json"

        products_landing.write_bytes(response.content)

        # 5. Verify source and landing counts

        source_counts = {
            "sales": count_csv_rows(sales_file),
            "branches": count_csv_rows(branches_file),
            "products": len(products)
        }

        landing_counts = {
            "sales": count_csv_rows(sales_landing),
            "branches": count_csv_rows(branches_landing),
            "products": len(
                json.loads(products_landing.read_bytes())
            )
        }

        if source_counts != landing_counts:
            raise ValueError("Source and landing counts differ")

        # 6. Record extraction metadata

        manifest = {
            "run_id": run_id,
            "processing_date": processing_date,
            "started_at": started_at,
            "completed_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "status": "success",
            "sources": {
                "sales": str(sales_file.relative_to(BASE_DIR)),
                "branches": str(
                    branches_file.relative_to(BASE_DIR)
                ),
                "products": PRODUCT_API_URL
            },
            "source_counts": source_counts,
            "landing_counts": landing_counts,
            "http_status": response.status_code
        }

        with open(
            batch_folder / "manifest.json",
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(manifest, file, indent=4)

        # 7. Publish the verified landing batch

        batch_folder.rename(run_folder)

    # 8. Display extraction summary

    print("\nEXTRACTION RESULTS")
    print("-" * 55)

    for source in source_counts:

        print(
            f"{source}: "
            f"source={source_counts[source]}, "
            f"landing={landing_counts[source]}"
        )

    print(f"\nLanding folder: {run_folder}")
    print("Status: SUCCESS")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--date",
        required=True,
        type=date.fromisoformat,
        help="Business date in YYYY-MM-DD format"
    )

    args = parser.parse_args()

    extract_data(args.date.isoformat())