import random
import json
from pathlib import Path
from datetime import date, timedelta

import pandas as pd
from faker import Faker


# Reproducibility
SEED = 42
random.seed(SEED)
Faker.seed(SEED)

fake = Faker()

# Project paths
BASE_DIR = Path(__file__).resolve().parents[1]

SALES_DIR = BASE_DIR / "data" / "source" / "sales"
REFERENCE_DIR = BASE_DIR / "data" / "source" / "reference"

SALES_DIR.mkdir(parents=True, exist_ok=True)
REFERENCE_DIR.mkdir(parents=True, exist_ok=True)


# 1. Generate branch reference data

branches = [
    {"branch_id": "B001", "branch_name": "Amman Branch", "city": "Amman"},
    {"branch_id": "B002", "branch_name": "Irbid Branch", "city": "Irbid"},
    {"branch_id": "B003", "branch_name": "Zarqa Branch", "city": "Zarqa"},
    {"branch_id": "B004", "branch_name": "Aqaba Branch", "city": "Aqaba"},
    {"branch_id": "B005", "branch_name": "Salt Branch", "city": "Salt"}
]

pd.DataFrame(branches).to_csv(
    REFERENCE_DIR / "branches.csv",
    index=False
)


# 2. Generate product reference data

categories = [
    "Groceries",
    "Electronics",
    "Clothing",
    "Household",
    "Personal Care"
]

products = []

for i in range(1, 51):

    category = categories[(i - 1) % len(categories)]

    products.append({
        "product_id": f"P{i:03d}",
        "product_name": f"{category} Product {i}",
        "category": category
    })

with open(
    REFERENCE_DIR / "products.json",
    "w",
    encoding="utf-8"
) as file:
    json.dump(products, file, indent=4)


# 3. Generate synthetic customers

customers = []

for i in range(1, 501):

    customers.append({
        "customer_id": f"C{i:04d}",
        "customer_name": fake.name(),
        "phone_number": f"555-01{i:04d}",
        "email": f"customer{i}@example.com"
    })


# 4. Generate daily sales data

start_date = date(2026, 12, 1)

number_of_days = 4
records_per_day = 1000

sale_line_counter = 1
order_counter = 1

total_generated = 0

for day in range(number_of_days):

    business_date = start_date + timedelta(days=day)

    sales = []

    while len(sales) < records_per_day:

        branch = random.choice(branches)
        customer = random.choice(customers)

        order_status = random.choices(
            ["completed", "cancelled"],
            weights=[85, 15],
            k=1
        )[0]

        order_id = f"O{order_counter:06d}"

        # An order can contain multiple sales lines
        number_of_lines = min(
            random.randint(1, 4),
            records_per_day - len(sales)
        )

        for _ in range(number_of_lines):

            product = random.choice(products)

            sales.append({
                "sale_line_id": f"SL{sale_line_counter:07d}",
                "order_id": order_id,
                "sale_date": business_date.isoformat(),
                "branch_id": branch["branch_id"],
                "product_id": product["product_id"],
                "quantity": random.randint(1, 10),
                "unit_price": round(random.uniform(1, 150), 2),
                "order_status": order_status,
                "customer_id": customer["customer_id"],
                "customer_name": customer["customer_name"],
                "phone_number": customer["phone_number"],
                "email": customer["email"]
            })

            sale_line_counter += 1

        order_counter += 1

    # 5. Introduce intentional data quality issues

    issue_indices = random.sample(range(len(sales)), 60)

    # Mixed date formats
    for i in issue_indices[0:10]:
        sales[i]["sale_date"] = business_date.strftime("%d/%m/%Y")

    # Missing required values
    for i in issue_indices[10:20]:
        sales[i]["product_id"] = None

    # Invalid branch reference
    for i in issue_indices[20:30]:
        sales[i]["branch_id"] = "B999"

    # Non-numeric unit price
    for i in issue_indices[30:40]:
        sales[i]["unit_price"] = "seven dollars"

    # Incorrect quantity data type
    for i in issue_indices[40:50]:
        sales[i]["quantity"] = "three"

    # Business rule violations
    for i in issue_indices[50:60]:
        sales[i]["unit_price"] = -5.00

    # Add 10 exact duplicate records
    duplicates = [
        sales[i].copy()
        for i in random.sample(range(len(sales)), 10)
    ]

    sales.extend(duplicates)

    # Shuffle records
    random.shuffle(sales)

    # 6. Save daily CSV file

    sales_df = pd.DataFrame(sales)

    output_file = SALES_DIR / f"sales_{business_date}.csv"

    sales_df.to_csv(output_file, index=False)

    total_generated += len(sales_df)

    print(f"{output_file.name}: {len(sales_df)} records")


# 7. Generation summary

print("\nData generation completed successfully.")
print(f"Random seed: {SEED}")
print(f"Business dates: {number_of_days}")
print(f"Total sales records: {total_generated}")
print(f"Branches: {len(branches)}")
print(f"Products: {len(products)}")
print(f"Synthetic customers: {len(customers)}")