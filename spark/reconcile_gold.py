import os
from pathlib import Path
from collections import Counter
from contextlib import closing
from decimal import Decimal

import psycopg2
from dotenv import load_dotenv
from pyspark.sql import SparkSession


BASE_DIR = Path(__file__).resolve().parents[1]

GOLD_PATH = (
    BASE_DIR / "data" / "gold" /
    "daily_branch_category_sales"
)

load_dotenv(BASE_DIR / ".env")


# Read PostgreSQL analytical records

with closing(
    psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.getenv("POSTGRES_PORT", "5435")),
        database=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD")
    )
) as connection:

    with connection.cursor() as cursor:

        cursor.execute("""
            SELECT
                sale_date,
                branch_id,
                category,
                total_revenue
            FROM analytics.daily_branch_category_sales
        """)

        pg_rows = cursor.fetchall()


# Read Gold Parquet

spark = (
    SparkSession.builder
    .appName("Retail Gold Reconciliation")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    gold_rows = (
        spark.read.parquet(str(GOLD_PATH))
        .select(
            "sale_date",
            "branch_id",
            "category",
            "total_revenue"
        )
        .collect()
    )

    def make_key(row):

        return (row[0], row[1], row[2])

    pg_keys = Counter(make_key(row) for row in pg_rows)
    gold_keys = Counter(make_key(row) for row in gold_rows)

    pg_duplicates = sum(
        count - 1 for count in pg_keys.values()
    )

    gold_duplicates = sum(
        count - 1 for count in gold_keys.values()
    )

    pg_data = {
        make_key(row): row[3]
        for row in pg_rows
    }

    gold_data = {
        make_key(row): row[3]
        for row in gold_rows
    }

    missing_keys = set(pg_data) - set(gold_data)
    unexpected_keys = set(gold_data) - set(pg_data)

    mismatches = [
        key
        for key in set(pg_data) & set(gold_data)
        if pg_data[key] != gold_data[key]
    ]

    pg_total = sum(pg_data.values(), Decimal("0.00"))
    gold_total = sum(gold_data.values(), Decimal("0.00"))

    difference = pg_total - gold_total

    print("=" * 55)
    print("POSTGRESQL AND GOLD RECONCILIATION")
    print("=" * 55)

    print("PostgreSQL records:", len(pg_rows))
    print("Gold records:", len(gold_rows))
    print("PostgreSQL duplicate keys:", pg_duplicates)
    print("Gold duplicate keys:", gold_duplicates)
    print("Missing Gold keys:", len(missing_keys))
    print("Unexpected Gold keys:", len(unexpected_keys))
    print("Revenue mismatches:", len(mismatches))
    print("PostgreSQL revenue:", pg_total)
    print("Gold revenue:", gold_total)
    print("Revenue difference:", difference)

    if (
        not pg_rows
        or not gold_rows
        or pg_duplicates
        or gold_duplicates
        or missing_keys
        or unexpected_keys
        or mismatches
        or difference != 0
    ):
        raise ValueError("Gold reconciliation failed")

    print("Status: SUCCESS")

finally:

    spark.stop()