import os
import json
from pathlib import Path
from contextlib import closing

import psycopg2
from dotenv import load_dotenv

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# Project paths

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"

LANDING = DATA_DIR / "landing"
BRONZE = DATA_DIR / "bronze"
SILVER = DATA_DIR / "silver"
GOLD = DATA_DIR / "gold"

load_dotenv(BASE_DIR / ".env")


# Select committed landing batches

def get_connection():

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.getenv("POSTGRES_PORT", "5435")),
        database=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD")
    )


def verify_manifest(folder, processing_date, run_id):

    manifest = json.loads(
        (folder / "manifest.json").read_text(
            encoding="utf-8"
        )
    )

    if (
        manifest.get("status") != "success"
        or manifest["processing_date"] != processing_date
        or manifest["run_id"] != run_id
    ):
        raise ValueError("Invalid landing manifest")

    return manifest


selected_runs = {}
expected_sales_count = 0

with closing(get_connection()) as connection:

    with connection.cursor() as cursor:

        cursor.execute("""
            SELECT DISTINCT
                _processing_date,
                _run_id
            FROM raw.sales
            ORDER BY _processing_date
        """)

        for processing_date, run_id in cursor.fetchall():

            processing_date = processing_date.isoformat()

            if processing_date in selected_runs:
                raise ValueError(
                    "Multiple committed runs for the same date"
                )

            folder = LANDING / processing_date / run_id

            manifest = verify_manifest(
                folder, processing_date, run_id
            )

            selected_runs[processing_date] = folder

            expected_sales_count += (
                manifest["landing_counts"]["sales"]
            )

        # Find the reference snapshot currently in PostgreSQL

        cursor.execute("""
            SELECT DISTINCT _processing_date, _run_id
            FROM raw.branches

            UNION

            SELECT DISTINCT _processing_date, _run_id
            FROM raw.products
        """)

        reference_runs = cursor.fetchall()


if not selected_runs:

    raise ValueError("No committed landing batches found")

if len(reference_runs) != 1:

    raise ValueError("Inconsistent reference snapshots")


reference_date, reference_run_id = reference_runs[0]

reference_date = reference_date.isoformat()

reference_folder = (
    LANDING / reference_date / reference_run_id
)

reference_manifest = verify_manifest(
    reference_folder,
    reference_date,
    reference_run_id
)

sales_paths = [
    str(folder / f"sales_{processing_date}.csv")
    for processing_date, folder in selected_runs.items()
]


print("=" * 55)
print("RETAIL PYSPARK DATA PIPELINE")
print("=" * 55)

for processing_date, folder in selected_runs.items():

    print(processing_date, ":", folder.name)

print("Total selected dates:", len(selected_runs))


# Initialize Spark

spark = (
    SparkSession.builder
    .appName("Retail Sales Data Pipeline")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("Spark version:", spark.version)


try:

    # 1. Read landing data

    sales_raw = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(sales_paths)
        .withColumn(
            "_source_file",
            F.input_file_name()
        )
        .withColumn(
            "_processing_date",
            F.to_date(
                F.regexp_extract(
                    "_source_file",
                    r"/landing/(\d{4}-\d{2}-\d{2})/",
                    1
                )
            )
        )
        .withColumn(
            "_run_id",
            F.regexp_extract(
                "_source_file",
                r"/landing/\d{4}-\d{2}-\d{2}/([^/]+)/",
                1
            )
        )
        .drop("_source_file")
    )

    branches_raw = (
        spark.read
        .option("header", True)
        .csv(str(reference_folder / "branches.csv"))
    )

    products_raw = (
        spark.read
        .option("multiLine", True)
        .json(str(reference_folder / "products.json"))
    )

    raw_count = sales_raw.count()

    if raw_count != expected_sales_count:

        raise ValueError("Landing sales count mismatch")

    if branches_raw.count() != reference_manifest[
        "landing_counts"
    ]["branches"]:

        raise ValueError("Branch count mismatch")

    if products_raw.count() != reference_manifest[
        "landing_counts"
    ]["products"]:

        raise ValueError("Product count mismatch")

    if sales_raw.filter(
        F.col("_processing_date").isNull()
        | (F.col("_run_id") == "")
    ).count() > 0:

        raise ValueError("Missing landing metadata")


    # 2. Write partitioned Bronze Parquet

    sales_raw.write.mode("overwrite") \
        .partitionBy("_processing_date") \
        .parquet(str(BRONZE / "sales"))

    branches_raw.write.mode("overwrite").parquet(
        str(BRONZE / "branches")
    )

    products_raw.write.mode("overwrite").parquet(
        str(BRONZE / "products")
    )

    bronze_sales = spark.read.parquet(
        str(BRONZE / "sales")
    )

    bronze_branches = spark.read.parquet(
        str(BRONZE / "branches")
    )

    bronze_products = spark.read.parquet(
        str(BRONZE / "products")
    )

    print("\nBRONZE LAYER VALIDATION")
    print("-" * 40)

    print("Sales:", bronze_sales.count())
    print("Branches:", bronze_branches.count())
    print("Products:", bronze_products.count())

    bronze_unique = bronze_sales.select(
        "sale_line_id"
    ).distinct().count()

    print("Unique sales lines:", bronze_unique)
    print("Duplicate records:", raw_count - bronze_unique)


    # 3. Clean reference data

    silver_branches = (
        bronze_branches
        .withColumn(
            "branch_id", F.trim("branch_id")
        )
        .filter(
            F.col("branch_id").isNotNull()
            & (F.col("branch_id") != "")
        )
        .dropDuplicates(["branch_id"])
    )

    silver_products = (
        bronze_products
        .withColumn(
            "product_id", F.trim("product_id")
        )
        .filter(
            F.col("product_id").isNotNull()
            & (F.col("product_id") != "")
        )
        .dropDuplicates(["product_id"])
    )


    # 4. Clean sales and correct data types

    def clean_text(column):

        return F.when(
            F.trim(F.col(column)) != "",
            F.trim(F.col(column))
        )


    silver_sales = bronze_sales.select(

        clean_text("sale_line_id").alias("sale_line_id"),
        clean_text("order_id").alias("order_id"),

        F.when(
            (
                F.trim("sale_date") ==
                F.date_format(
                    "_processing_date", "yyyy-MM-dd"
                )
            )
            |
            (
                F.trim("sale_date") ==
                F.date_format(
                    "_processing_date", "dd/MM/yyyy"
                )
            ),
            F.col("_processing_date")
        ).alias("sale_date"),

        clean_text("branch_id").alias("branch_id"),
        clean_text("product_id").alias("product_id"),

        F.when(
            F.trim("quantity").rlike(r"^-?[0-9]{1,9}$"),
            F.trim("quantity").cast("integer")
        ).alias("quantity"),

        F.when(
            F.trim("unit_price").rlike(
                r"^-?[0-9]{1,10}([.][0-9]{1,2})?$"
            ),
            F.trim("unit_price").cast("decimal(12,2)")
        ).alias("unit_price"),

        F.lower(
            F.trim("order_status")
        ).alias("order_status"),

        "_processing_date",
        "_run_id"
    )


    # 5. Remove duplicate sales lines

    dedup_window = (
        Window.partitionBy("sale_line_id")
        .orderBy(
            F.col("_processing_date").desc(),
            F.col("_run_id").desc()
        )
    )

    silver_sales = (
        silver_sales
        .withColumn(
            "row_num",
            F.row_number().over(dedup_window)
        )
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )


    # 6. Apply validation rules

    required_fields = [
        "sale_line_id",
        "order_id",
        "sale_date",
        "branch_id",
        "product_id",
        "quantity",
        "unit_price"
    ]

    silver_sales = (
        silver_sales
        .dropna(subset=required_fields)
        .filter(F.col("quantity") > 0)
        .filter(F.col("unit_price") >= 0)
        .filter(
            F.col("order_status").isin(
                "completed", "cancelled"
            )
        )
        .join(
            silver_branches.select("branch_id"),
            on="branch_id",
            how="left_semi"
        )
        .join(
            silver_products.select("product_id"),
            on="product_id",
            how="left_semi"
        )
    )


    # 7. Calculate sales revenue

    silver_sales = (
        silver_sales
        .withColumn(
            "line_revenue",
            F.when(
                F.col("order_status") == "completed",
                F.col("quantity") * F.col("unit_price")
            )
            .otherwise(0)
            .cast("decimal(18,2)")
        )
        .drop("_processing_date")
    )


    # 8. Write partitioned Silver Parquet

    silver_sales.write.mode("overwrite") \
        .partitionBy("sale_date") \
        .parquet(str(SILVER / "sales"))

    silver_branches.write.mode("overwrite").parquet(
        str(SILVER / "branches")
    )

    silver_products.write.mode("overwrite").parquet(
        str(SILVER / "products")
    )

    silver_sales = spark.read.parquet(
        str(SILVER / "sales")
    )

    silver_branches = spark.read.parquet(
        str(SILVER / "branches")
    )

    silver_products = spark.read.parquet(
        str(SILVER / "products")
    )

    silver_count = silver_sales.count()

    silver_unique = silver_sales.select(
        "sale_line_id"
    ).distinct().count()

    if silver_count != silver_unique:

        raise ValueError("Duplicate Silver sales keys")


    print("\nSILVER LAYER VALIDATION")
    print("-" * 40)

    print("Cleaned records:", silver_count)
    print("Unique sales lines:", silver_unique)
    print("Duplicate records:", silver_count - silver_unique)
    print("Removed records:", raw_count - silver_count)

    silver_sales.agg(
        F.sum("line_revenue").alias("total_revenue")
    ).show()


    # 9. Create Gold aggregation

    gold_sales = (
        silver_sales
        .filter(F.col("order_status") == "completed")
        .join(
            silver_branches.select(
                "branch_id", "branch_name"
            ),
            on="branch_id",
            how="inner"
        )
        .join(
            silver_products.select(
                "product_id", "category"
            ),
            on="product_id",
            how="inner"
        )
        .groupBy(
            "sale_date",
            "branch_id",
            "branch_name",
            "category"
        )
        .agg(
            F.sum("line_revenue")
            .cast("decimal(18,2)")
            .alias("total_revenue")
        )
    )


    # 10. Write partitioned Gold Parquet

    gold_sales.write.mode("overwrite") \
        .partitionBy("sale_date") \
        .parquet(
            str(GOLD / "daily_branch_category_sales")
        )

    gold_sales = spark.read.parquet(
        str(GOLD / "daily_branch_category_sales")
    )


    # 11. Validate Gold results

    gold_count = gold_sales.count()

    gold_unique = gold_sales.select(
        "sale_date", "branch_id", "category"
    ).distinct().count()

    if gold_count != gold_unique:

        raise ValueError("Duplicate Gold reporting keys")

    silver_revenue = silver_sales.agg(
        F.sum("line_revenue")
    ).first()[0]

    gold_revenue = gold_sales.agg(
        F.sum("total_revenue")
    ).first()[0]

    if silver_revenue != gold_revenue:

        raise ValueError("Silver and Gold revenue mismatch")


    print("\nGOLD LAYER VALIDATION")
    print("-" * 40)

    print("Gold records:", gold_count)
    print("Unique business keys:", gold_unique)
    print("Total revenue:", gold_revenue)

    gold_sales.groupBy("sale_date").agg(
        F.count("*").alias("gold_records"),
        F.sum("total_revenue").alias("daily_revenue")
    ).orderBy("sale_date").show()


    # 12. Verify physical partitions

    for layer_path, partition_column in [
        (BRONZE / "sales", "_processing_date"),
        (SILVER / "sales", "sale_date"),
        (GOLD / "daily_branch_category_sales", "sale_date")
    ]:

        print("\nFolder:", layer_path)

        for folder in sorted(
            layer_path.glob(f"{partition_column}=*")
        ):
            print(folder.name)


    print("\nStatus: SUCCESS")

finally:

    spark.stop()