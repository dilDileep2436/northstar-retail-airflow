
import csv
import os
import random
from datetime import date, timedelta
from decimal import Decimal

OUTPUT_DIR = "data/benchmark/orders_v1/raw"

TARGET_BYTES = 2 * 1024 * 1024 * 1024
ROWS_PER_FILE = 250_000

CATEGORIES = [
    "Electronics", "Clothing", "Home",
    "Grocery", "Sports", "Beauty",
    "Books", "Toys"
]

CITIES = [
    "Hyderabad", "Bengaluru", "Chennai",
    "Mumbai", "Delhi", "Pune",
    "Kolkata", "Ahmedabad"
]

STATUSES = [
    "DELIVERED", "SHIPPED", "PROCESSING",
    "CANCELLED", "RETURNED"
]

PAYMENTS = [
    "UPI", "CARD", "NETBANKING",
    "COD", "WALLET"
]

REGIONS = ["North", "South", "East", "West"]

START_DATE = date(2025, 1, 1)
END_DATE = date(2026, 12, 31)

os.makedirs(OUTPUT_DIR, exist_ok=True)

headers = [
    "order_id",
    "customer_id",
    "order_date",
    "product_id",
    "category",
    "quantity",
    "unit_price",
    "total_amount",
    "order_status",
    "shipping_city",
    "payment_method",
    "region",
]

date_range = (END_DATE - START_DATE).days

total_bytes = 0
total_rows = 0
file_number = 1

random.seed(42)

while total_bytes < TARGET_BYTES:

    filename = os.path.join(
        OUTPUT_DIR,
        f"orders_{file_number:04d}.csv"
    )

    rows_written = 0

    with open(filename, "w", newline="", encoding="utf-8") as f:

        writer = csv.writer(f)
        writer.writerow(headers)

        while rows_written < ROWS_PER_FILE:

            order_id = f"ORD{total_rows + 1:010d}"
            customer_id = f"CUST{random.randint(1, 500000):06d}"

            order_date = START_DATE + timedelta(
                days=random.randint(0, date_range)
            )

            category = random.choice(CATEGORIES)
            city_index = random.randrange(len(CITIES))
            city = CITIES[city_index]

            quantity = random.randint(1, 10)

            unit_price = Decimal(
                str(round(random.uniform(10, 5000), 2))
            )

            total_amount = quantity * unit_price

            writer.writerow([
                order_id,
                customer_id,
                order_date.isoformat(),
                f"PROD{random.randint(1, 5000):05d}",
                category,
                quantity,
                f"{unit_price:.2f}",
                f"{total_amount:.2f}",
                random.choice(STATUSES),
                city,
                random.choice(PAYMENTS),
                REGIONS[city_index % len(REGIONS)],
            ])

            rows_written += 1
            total_rows += 1

    file_size = os.path.getsize(filename)
    total_bytes += file_size

    print(
        f"Created {filename} | "
        f"Rows: {rows_written:,} | "
        f"File: {file_size / (1024**2):.2f} MB | "
        f"Total: {total_bytes / (1024**3):.2f} GB"
    )

    file_number += 1

print("\nGeneration completed.")
print(f"Total rows: {total_rows:,}")
print(f"Total files: {file_number - 1}")
print(f"Total size: {total_bytes / (1024**3):.2f} GB")
