"""Central configuration: paths used across every stage of the pipeline.

Keeping paths in one place means bronze/silver/gold scripts never hardcode
strings, and the whole project can be relocated by changing BASE_DIR.
"""

from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

DATA_DIR = BASE_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
RAW_CUSTOMERS_DIR = RAW_DIR / "customers"
RAW_PRODUCTS_DIR = RAW_DIR / "products"
RAW_ORDERS_DIR = RAW_DIR / "orders"

BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
QUARANTINE_DIR = DATA_DIR / "quarantine"

LOG_DIR = BASE_DIR / "logs"

# Bronze (raw, append-only, one table per source entity)
BRONZE_CUSTOMERS = str(BRONZE_DIR / "customers")
BRONZE_PRODUCTS = str(BRONZE_DIR / "products")
BRONZE_ORDERS = str(BRONZE_DIR / "orders")

# Silver (cleaned, conformed, deduplicated / SCD2 where noted)
SILVER_DIM_CUSTOMER = str(SILVER_DIR / "dim_customer")  # SCD Type 2
SILVER_DIM_PRODUCT = str(SILVER_DIR / "dim_product")
SILVER_FACT_ORDERS = str(SILVER_DIR / "fact_orders")

# Gold (star schema for consumption + business marts)
GOLD_DIM_CUSTOMER = str(GOLD_DIR / "dim_customer")
GOLD_DIM_PRODUCT = str(GOLD_DIR / "dim_product")
GOLD_FACT_ORDERS = str(GOLD_DIR / "fact_orders")
GOLD_DAILY_REVENUE = str(GOLD_DIR / "daily_revenue_by_category")
GOLD_CUSTOMER_LTV = str(GOLD_DIR / "customer_ltv")

for _d in (RAW_CUSTOMERS_DIR, RAW_PRODUCTS_DIR, RAW_ORDERS_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, QUARANTINE_DIR, LOG_DIR):
    _d.mkdir(parents=True, exist_ok=True)
