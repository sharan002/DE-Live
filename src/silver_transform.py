"""SILVER layer: clean, conform, de-duplicate, apply data-quality gates,
and build conformed dimension/fact tables.

Concepts demonstrated here:
  - Type casting (bronze strings -> real types) with `try_cast` semantics
    so a bad value becomes NULL instead of failing the whole job
  - Data-quality gate: bad rows are quarantined, not silently dropped
    (see src/data_quality.py)
  - De-duplication with a window function, keeping the latest record
  - SCD Type 2 for dim_customer via a two-pass Delta MERGE (close the old
    "current" row, insert a fresh current row) - the standard pattern for
    tracking history of slowly changing attributes
  - Idempotent upserts (MERGE) for dim_product / fact_orders: re-running
    this script never creates duplicates
  - Referential awareness: orphaned foreign keys are logged, not dropped,
    because the dimension may simply not have caught up yet (a common
    real-world "late arriving dimension" situation)

Run directly:
    python -m src.silver_transform
"""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, functions as F

from src.config import (
    BRONZE_CUSTOMERS,
    BRONZE_ORDERS,
    BRONZE_PRODUCTS,
    SILVER_DIM_CUSTOMER,
    SILVER_DIM_PRODUCT,
    SILVER_FACT_ORDERS,
)
from src.data_quality import check_not_null, check_positive, drop_duplicates_keep_latest
from src.utils.logger import get_logger
from src.utils.spark_session import get_spark

log = get_logger("silver_transform")


def _is_delta_table(spark, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def try_cast(column: str, target_type: str):
    """Casts a raw string column, yielding NULL instead of a job failure on bad input."""
    return F.expr(f"try_cast({column} as {target_type})")


# --------------------------------------------------------------------------
# dim_product (simple upsert, no history needed for this project)
# --------------------------------------------------------------------------
def clean_products(spark) -> DataFrame:
    raw = spark.read.format("delta").load(BRONZE_PRODUCTS)
    cast = raw.select(
        try_cast("product_id", "int").alias("product_id"),
        F.col("product_name"),
        F.col("category"),
        try_cast("unit_price", "double").alias("unit_price"),
        F.col("_ingest_ts"),
    )
    cast = check_not_null(cast, ["product_id", "product_name"], "products")
    return drop_duplicates_keep_latest(cast, ["product_id"], "_ingest_ts").drop("_ingest_ts")


def upsert_dim_product(spark, clean_df: DataFrame) -> None:
    if not _is_delta_table(spark, SILVER_DIM_PRODUCT):
        clean_df.write.format("delta").mode("overwrite").save(SILVER_DIM_PRODUCT)
        log.info("dim_product: initial load of %d rows", clean_df.count())
        return

    target = DeltaTable.forPath(spark, SILVER_DIM_PRODUCT)
    (
        target.alias("t")
        .merge(clean_df.alias("s"), "t.product_id = s.product_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    log.info("dim_product: merge complete")


# --------------------------------------------------------------------------
# dim_customer (SCD Type 2 - full change history is preserved)
# --------------------------------------------------------------------------
TRACKED_CUSTOMER_COLS = ["name", "email", "city"]


def clean_customers(spark) -> DataFrame:
    raw = spark.read.format("delta").load(BRONZE_CUSTOMERS)
    cast = raw.select(
        try_cast("customer_id", "int").alias("customer_id"),
        F.col("name"),
        F.col("email"),
        F.col("city"),
        try_cast("signup_date", "date").alias("signup_date"),
        F.col("_ingest_ts"),
    )
    cast = check_not_null(cast, ["customer_id", "email"], "customers")
    return drop_duplicates_keep_latest(cast, ["customer_id"], "_ingest_ts").drop("_ingest_ts")


def upsert_scd2_customer(spark, clean_df: DataFrame) -> None:
    if not _is_delta_table(spark, SILVER_DIM_CUSTOMER):
        initial = (
            clean_df.withColumn("effective_date", F.col("signup_date"))
            .withColumn("end_date", F.lit(None).cast("date"))
            .withColumn("is_current", F.lit(True))
        )
        initial.write.format("delta").mode("overwrite").save(SILVER_DIM_CUSTOMER)
        log.info("dim_customer: initial SCD2 load of %d rows", initial.count())
        return

    target = DeltaTable.forPath(spark, SILVER_DIM_CUSTOMER)
    current_df = target.toDF().filter("is_current = true")

    change_condition = None
    for c in TRACKED_CUSTOMER_COLS:
        cond = F.col(f"s.{c}") != F.col(f"c.{c}")
        change_condition = cond if change_condition is None else (change_condition | cond)

    changed_or_new = (
        clean_df.alias("s")
        .join(current_df.alias("c"), "customer_id", "left")
        .where(F.col("c.customer_id").isNull() | change_condition)
        .select("s.*")
    )

    changed_count = changed_or_new.count()
    if changed_count == 0:
        log.info("dim_customer: no new or changed customers, SCD2 table untouched")
        return

    # Pass 1: close the current record for anyone whose tracked attributes changed.
    # Brand-new customer_ids simply have no match here, so nothing to close.
    (
        target.alias("t")
        .merge(changed_or_new.alias("s"), "t.customer_id = s.customer_id AND t.is_current = true")
        .whenMatchedUpdate(set={"is_current": F.lit(False), "end_date": F.current_date()})
        .execute()
    )

    # Pass 2: insert a fresh "current" version for both new and changed customers.
    to_insert = (
        changed_or_new.withColumn("effective_date", F.current_date())
        .withColumn("end_date", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
    )
    to_insert.write.format("delta").mode("append").save(SILVER_DIM_CUSTOMER)
    log.info("dim_customer: SCD2 - inserted %d new/changed customer version(s)", changed_count)


# --------------------------------------------------------------------------
# fact_orders (idempotent upsert keyed on order_id)
# --------------------------------------------------------------------------
def clean_orders(spark) -> DataFrame:
    raw = spark.read.format("delta").load(BRONZE_ORDERS)
    cast = raw.select(
        try_cast("order_id", "int").alias("order_id"),
        try_cast("customer_id", "int").alias("customer_id"),
        try_cast("product_id", "int").alias("product_id"),
        try_cast("quantity", "int").alias("quantity"),
        try_cast("order_date", "date").alias("order_date"),
        F.col("order_status"),
        F.col("_ingest_ts"),
    )
    cast = check_not_null(cast, ["order_id", "customer_id", "product_id"], "orders")
    cast = check_positive(cast, "quantity", "orders")
    return drop_duplicates_keep_latest(cast, ["order_id"], "_ingest_ts").drop("_ingest_ts")


def _log_orphan_keys(clean_orders_df: DataFrame) -> None:
    dim_customer_ids = {r.customer_id for r in _safe_distinct(SILVER_DIM_CUSTOMER, "customer_id")}
    dim_product_ids = {r.product_id for r in _safe_distinct(SILVER_DIM_PRODUCT, "product_id")}
    if dim_customer_ids:
        orphan_customers = clean_orders_df.filter(~F.col("customer_id").isin(dim_customer_ids)).count()
        if orphan_customers:
            log.warning("orders: %d rows reference a customer_id not (yet) in dim_customer", orphan_customers)
    if dim_product_ids:
        orphan_products = clean_orders_df.filter(~F.col("product_id").isin(dim_product_ids)).count()
        if orphan_products:
            log.warning("orders: %d rows reference a product_id not (yet) in dim_product", orphan_products)


def _safe_distinct(path: str, col: str):
    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession()
    if not _is_delta_table(spark, path):
        return []
    return spark.read.format("delta").load(path).select(col).distinct().collect()


def upsert_fact_orders(spark, clean_df: DataFrame) -> None:
    if not _is_delta_table(spark, SILVER_FACT_ORDERS):
        clean_df.write.format("delta").mode("overwrite").partitionBy("order_date").save(SILVER_FACT_ORDERS)
        log.info("fact_orders: initial load of %d rows", clean_df.count())
        return

    target = DeltaTable.forPath(spark, SILVER_FACT_ORDERS)
    (
        target.alias("t")
        .merge(clean_df.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    log.info("fact_orders: merge complete (%d source rows considered)", clean_df.count())


def run(spark) -> None:
    products = clean_products(spark)
    upsert_dim_product(spark, products)

    customers = clean_customers(spark)
    upsert_scd2_customer(spark, customers)

    orders = clean_orders(spark)
    _log_orphan_keys(orders)
    upsert_fact_orders(spark, orders)


if __name__ == "__main__":
    spark = get_spark("silver-transform")
    try:
        run(spark)
    finally:
        spark.stop()
