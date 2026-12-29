import json
from pathlib import Path

import pandas as pd


BASE_DIR = Path(__file__).resolve().parents[1]

SALES_DIR = BASE_DIR / "data" / "source" / "sales"
REFERENCE_DIR = BASE_DIR / "data" / "source" / "reference"


# Load reference data
branches = pd.read_csv(REFERENCE_DIR / "branches.csv")

with open(
    REFERENCE_DIR / "products.json",
    encoding="utf-8"
) as file:
    products = pd.DataFrame(json.load(file))


# Load all daily sales files
sales_files = sorted(SALES_DIR.glob("sales_*.csv"))

sales = pd.concat(
    [pd.read_csv(file, dtype=str) for file in sales_files],
    ignore_index=True
)


# Convert numerical columns for validation
quantity = pd.to_numeric(
    sales["quantity"], errors="coerce"
)

unit_price = pd.to_numeric(
    sales["unit_price"], errors="coerce"
)


# Dataset summary
print("=" * 55)
print("SOURCE DATA VALIDATION")
print("=" * 55)

print(f"Sales files: {len(sales_files)}")
print(f"Total sales records: {len(sales)}")
print(f"Unique sales lines: {sales['sale_line_id'].nunique()}")
print(f"Unique orders: {sales['order_id'].nunique()}")
print(f"Branches: {len(branches)}")
print(f"Products: {len(products)}")


# Data quality validation
print("\nDATA QUALITY ISSUES")
print("-" * 55)

print(
    "Mixed date formats:",
    sales["sale_date"].str.contains("/", na=False).sum()
)

print(
    "Missing product IDs:",
    sales["product_id"].isna().sum()
)

print(
    "Exact duplicate rows:",
    sales.duplicated().sum()
)

print(
    "Duplicate sales line IDs:",
    sales["sale_line_id"].duplicated().sum()
)

print(
    "Invalid branch IDs:",
    (~sales["branch_id"].isin(branches["branch_id"])).sum()
)

print(
    "Invalid product IDs:",
    (
        sales["product_id"].notna()
        & ~sales["product_id"].isin(products["product_id"])
    ).sum()
)

print(
    "Non-numeric quantities:",
    (sales["quantity"].notna() & quantity.isna()).sum()
)

print(
    "Non-numeric unit prices:",
    (sales["unit_price"].notna() & unit_price.isna()).sum()
)

print(
    "Negative unit prices:",
    (unit_price < 0).sum()
)

print(
    "Completed sales with invalid quantity or price:",
    (
        (sales["order_status"] == "completed")
        & ((quantity <= 0) | (unit_price < 0))
    ).sum()
)


# Sensitive fields
print("\nSENSITIVE FIELDS")
print("-" * 55)

sensitive_fields = [
    "customer_id",
    "customer_name",
    "phone_number",
    "email"
]

for field in sensitive_fields:
    print(f"{field}: {'Present' if field in sales.columns else 'Missing'}")


# Daily file counts
print("\nDAILY FILE COUNTS")
print("-" * 55)

for file in sales_files:
    daily_sales = pd.read_csv(file)
    print(f"{file.name}: {len(daily_sales)} records")

print("\nValidation completed.")