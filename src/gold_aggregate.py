"""GOLD layer: star schema for consumption + ready-to-query business marts.

Concepts demonstrated here:
  - Star schema: dim_customer, dim_product, fact_orders
  - Point-in-time SCD2 join: each order is matched to the version of the
    customer dimension that was *current on the order date*
    (order_date BETWEEN effective_date AND end_date), not just "whoever
    the customer is today" - this is the entire reason SCD2 exists
  - Business marts built with simple aggregations (GROUP BY) on top of
    the star schema, the kind of table a BI tool would query directly
  - Gold tables are full rebuilds from silver on every run (cheap here
    because the dataset is tiny) - overwrite is safe and simple; a
    production system with larger data would incrementalize this too
  - OPTIMIZE to compact small files after writes

Run directly:
    python -m src.gold_aggregate
"""

from pyspark.sql import functions as F

from src.config import (
    GOLD_CUSTOMER_LTV,
    GOLD_DAILY_REVENUE,
    GOLD_DIM_CUSTOMER,
    GOLD_DIM_PRODUCT,
    GOLD_FACT_ORDERS,
    SILVER_DIM_CUSTOMER,
    SILVER_DIM_PRODUCT,
    SILVER_FACT_ORDERS,
)
from src.utils.logger import get_logger
from src.utils.spark_session import get_spark

log = get_logger("gold_aggregate")


def build_dimensions(spark):
    dim_customer = spark.read.format("delta").load(SILVER_DIM_CUSTOMER)
    dim_product = spark.read.format("delta").load(SILVER_DIM_PRODUCT)

    dim_customer.write.format("delta").mode("overwrite").save(GOLD_DIM_CUSTOMER)
    dim_product.write.format("delta").mode("overwrite").save(GOLD_DIM_PRODUCT)
    log.info("gold dim_customer (%d rows, full SCD2 history) and dim_product (%d rows) written",
             dim_customer.count(), dim_product.count())
    return dim_customer, dim_product


def build_fact_orders(spark, dim_customer, dim_product):
    fact_silver = spark.read.format("delta").load(SILVER_FACT_ORDERS)

    # Point-in-time SCD2 join: pick the customer dimension row that was
    # "current" on the order's date, not just today's current row.
    point_in_time_customer = (
        fact_silver.alias("f")
        .join(
            dim_customer.alias("c"),
            (F.col("f.customer_id") == F.col("c.customer_id"))
            & (F.col("f.order_date") >= F.col("c.effective_date"))
            & (F.col("c.end_date").isNull() | (F.col("f.order_date") < F.col("c.end_date"))),
            "left",
        )
        .select(
            "f.*",
            F.col("c.name").alias("customer_name"),
            F.col("c.city").alias("customer_city"),
        )
    )

    fact_gold = (
        point_in_time_customer.alias("f")
        .join(dim_product.alias("p"), F.col("f.product_id") == F.col("p.product_id"), "left")
        .select(
            "f.order_id",
            "f.order_date",
            "f.order_status",
            "f.customer_id",
            "f.customer_name",
            "f.customer_city",
            "f.product_id",
            F.col("p.product_name"),
            F.col("p.category"),
            "f.quantity",
            F.col("p.unit_price"),
            (F.col("f.quantity") * F.col("p.unit_price")).alias("line_total"),
        )
    )

    fact_gold.write.format("delta").mode("overwrite").partitionBy("order_date").save(GOLD_FACT_ORDERS)
    log.info("gold fact_orders written (%d rows)", fact_gold.count())
    return fact_gold


def build_daily_revenue_mart(spark, fact_gold):
    mart = (
        fact_gold.filter(F.col("order_status") == "COMPLETED")
        .groupBy("order_date", "category")
        .agg(
            F.sum("line_total").alias("revenue"),
            F.sum("quantity").alias("units_sold"),
            F.countDistinct("order_id").alias("order_count"),
        )
        .orderBy("order_date", "category")
    )
    mart.write.format("delta").mode("overwrite").save(GOLD_DAILY_REVENUE)
    log.info("gold daily_revenue_by_category written (%d rows)", mart.count())


def build_customer_ltv_mart(spark, fact_gold, dim_customer):
    current_customers = dim_customer.filter("is_current = true").select("customer_id", "name", "city")
    mart = (
        fact_gold.filter(F.col("order_status") == "COMPLETED")
        .groupBy("customer_id")
        .agg(
            F.sum("line_total").alias("total_spend"),
            F.countDistinct("order_id").alias("order_count"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
        )
        .join(current_customers, "customer_id", "left")
        .select("customer_id", "name", "city", "total_spend", "order_count", "first_order_date", "last_order_date")
        .orderBy(F.col("total_spend").desc())
    )
    mart.write.format("delta").mode("overwrite").save(GOLD_CUSTOMER_LTV)
    log.info("gold customer_ltv written (%d rows)", mart.count())


def _optimize(spark, path: str) -> None:
    spark.sql(f"OPTIMIZE delta.`{path}`")


def run(spark) -> None:
    dim_customer, dim_product = build_dimensions(spark)
    fact_gold = build_fact_orders(spark, dim_customer, dim_product)
    build_daily_revenue_mart(spark, fact_gold)
    build_customer_ltv_mart(spark, fact_gold, dim_customer)

    for path in (GOLD_DIM_CUSTOMER, GOLD_DIM_PRODUCT, GOLD_FACT_ORDERS, GOLD_DAILY_REVENUE, GOLD_CUSTOMER_LTV):
        _optimize(spark, path)
    log.info("gold layer: OPTIMIZE complete on all tables")


if __name__ == "__main__":
    spark = get_spark("gold-aggregate")
    try:
        run(spark)
    finally:
        spark.stop()
