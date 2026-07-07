"""Generates synthetic source-system CSV files that land in data/raw/.

Two "batches" simulate two days of an upstream system dropping files:
  Day 1 (2026-07-06): initial full load - products, customers, orders
  Day 2 (2026-07-07): incremental load - a few NEW customers, a few
                       UPDATED customers (city/email changed -> triggers
                       SCD Type 2 in silver), and a new day of orders.

A handful of intentionally bad rows are mixed into the Day 2 files
(null keys, negative quantity, duplicate id) so the data-quality gate
in silver has something real to catch and quarantine.

Run directly to (re)create the raw files:
    python -m src.generate_data
"""

import csv
import random

from src.config import RAW_CUSTOMERS_DIR, RAW_ORDERS_DIR, RAW_PRODUCTS_DIR
from src.utils.logger import get_logger

log = get_logger("generate_data")

random.seed(42)

CATEGORIES = ["Electronics", "Home & Kitchen", "Books", "Sportswear"]
FIRST_NAMES = ["Asha", "Ravi", "Meera", "Karan", "Divya", "Arjun", "Priya", "Vikram", "Sneha", "Rohan"]
LAST_NAMES = ["Sharma", "Patel", "Nair", "Iyer", "Reddy", "Gupta", "Menon", "Rao", "Verma", "Singh"]
CITIES_BATCH1 = ["Bengaluru", "Chennai", "Pune", "Hyderabad", "Mumbai"]
CITIES_BATCH2 = ["Delhi", "Kochi", "Ahmedabad"]  # some customers "relocate" here in batch 2


def _write_csv(path, fieldnames, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    log.info("wrote %d rows -> %s", len(rows), path)


def generate_products():
    rows = []
    for i in range(1, 16):
        rows.append(
            {
                "product_id": i,
                "product_name": f"Product-{i:02d}",
                "category": CATEGORIES[i % len(CATEGORIES)],
                "unit_price": round(random.uniform(5, 500), 2),
            }
        )
    _write_csv(
        RAW_PRODUCTS_DIR / "products_2026-07-06.csv",
        ["product_id", "product_name", "category", "unit_price"],
        rows,
    )


def generate_customers_batch1():
    rows = []
    for i in range(1, 31):
        name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
        rows.append(
            {
                "customer_id": i,
                "name": name,
                "email": f"customer{i}@example.com",
                "city": random.choice(CITIES_BATCH1),
                "signup_date": "2026-07-06",
            }
        )
    # a couple of intentionally dirty rows to prove the DQ gate works from day one
    rows.append({"customer_id": "", "name": "Bad Row", "email": "", "city": "Nowhere", "signup_date": "2026-07-06"})
    rows.append(rows[4].copy())  # exact duplicate of an existing customer_id
    _write_csv(
        RAW_CUSTOMERS_DIR / "customers_2026-07-06.csv",
        ["customer_id", "name", "email", "city", "signup_date"],
        rows,
    )


def generate_customers_batch2():
    rows = []
    # 5 brand-new customers
    for i in range(31, 36):
        name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
        rows.append(
            {
                "customer_id": i,
                "name": name,
                "email": f"customer{i}@example.com",
                "city": random.choice(CITIES_BATCH1 + CITIES_BATCH2),
                "signup_date": "2026-07-07",
            }
        )
    # 5 existing customers "move city" / change email -> drives SCD2 in silver
    for cid in (3, 7, 12, 18, 25):
        rows.append(
            {
                "customer_id": cid,
                "name": f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}",
                "email": f"customer{cid}.updated@example.com",
                "city": random.choice(CITIES_BATCH2),
                "signup_date": "2026-07-06",  # original signup date, unchanged
            }
        )
    _write_csv(
        RAW_CUSTOMERS_DIR / "customers_2026-07-07.csv",
        ["customer_id", "name", "email", "city", "signup_date"],
        rows,
    )


def generate_orders_batch1():
    rows = []
    for order_id in range(1, 101):
        rows.append(
            {
                "order_id": order_id,
                "customer_id": random.randint(1, 30),
                "product_id": random.randint(1, 15),
                "quantity": random.randint(1, 5),
                "order_date": "2026-07-06",
                "order_status": random.choice(["COMPLETED", "COMPLETED", "COMPLETED", "CANCELLED"]),
            }
        )
    _write_csv(
        RAW_ORDERS_DIR / "orders_2026-07-06.csv",
        ["order_id", "customer_id", "product_id", "quantity", "order_date", "order_status"],
        rows,
    )


def generate_orders_batch2():
    rows = []
    for order_id in range(101, 181):
        rows.append(
            {
                "order_id": order_id,
                "customer_id": random.randint(1, 35),  # can reference the new-in-batch2 customers
                "product_id": random.randint(1, 15),
                "quantity": random.randint(1, 5),
                "order_date": "2026-07-07",
                "order_status": random.choice(["COMPLETED", "COMPLETED", "COMPLETED", "CANCELLED"]),
            }
        )
    # intentionally bad rows for the data-quality gate to quarantine
    rows.append({"order_id": 181, "customer_id": "", "product_id": 3, "quantity": 2, "order_date": "2026-07-07", "order_status": "COMPLETED"})
    rows.append({"order_id": 182, "customer_id": 5, "product_id": 9, "quantity": -3, "order_date": "2026-07-07", "order_status": "COMPLETED"})
    rows.append(rows[0].copy())  # duplicate order_id
    _write_csv(
        RAW_ORDERS_DIR / "orders_2026-07-07.csv",
        ["order_id", "customer_id", "product_id", "quantity", "order_date", "order_status"],
        rows,
    )


def generate_day1():
    generate_products()
    generate_customers_batch1()
    generate_orders_batch1()


def generate_day2():
    generate_customers_batch2()
    generate_orders_batch2()


if __name__ == "__main__":
    import sys

    # Two calls, two days, on purpose: run "day1", process the pipeline,
    # then run "day2" and process again. That's what makes the incremental
    # bronze ingest and the SCD2 change-tracking in silver actually visible
    # instead of loading everything as one big initial batch.
    mode = sys.argv[1] if len(sys.argv) > 1 else "day1"
    if mode == "day1":
        generate_day1()
    elif mode == "day2":
        generate_day2()
    elif mode == "all":
        generate_day1()
        generate_day2()
    else:
        raise SystemExit(f"unknown mode {mode!r}, expected: day1 | day2 | all")
    log.info("raw data generation complete (mode=%s)", mode)
