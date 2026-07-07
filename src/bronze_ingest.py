"""BRONZE layer: land raw source files into Delta with zero transformation.

Concepts demonstrated here:
  - Schema enforcement on read (explicit StructType, no inferSchema)
  - Bronze keeps everything as strings ("raw fidelity") - casting/cleaning
    is a silver concern, not a bronze one
  - Ingestion metadata columns (_source_file, _ingest_ts, _ingest_date)
  - Incremental / idempotent ingestion: a file already present in bronze
    (by _source_file) is never re-appended, so re-running this script is
    always safe
  - Partitioning bronze by _ingest_date
  - ACID append via Delta - a crashed/half-run never leaves a torn table

Run directly:
    python -m src.bronze_ingest
"""

from glob import glob

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.config import (
    BRONZE_CUSTOMERS,
    BRONZE_ORDERS,
    BRONZE_PRODUCTS,
    RAW_CUSTOMERS_DIR,
    RAW_ORDERS_DIR,
    RAW_PRODUCTS_DIR,
)
from src.utils.logger import get_logger
from src.utils.spark_session import get_spark

log = get_logger("bronze_ingest")

# Bronze schemas are intentionally all-strings: the raw layer should never
# fail because a value doesn't cast cleanly. Type casting happens in silver.
CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("signup_date", StringType(), True),
    ]
)

PRODUCTS_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("unit_price", StringType(), True),
    ]
)

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("order_status", StringType(), True),
    ]
)


def ingest_source(spark, source_name: str, raw_dir, bronze_path: str, schema: StructType) -> int:
    files = sorted(glob(str(raw_dir / "*.csv")))
    if not files:
        log.info("[%s] no raw files found in %s", source_name, raw_dir)
        return 0

    df_all = (
        spark.read.option("header", "true")
        .schema(schema)
        .csv(files)
        .withColumn("_source_file", F.input_file_name())
    )

    already_ingested: set[str] = set()
    if _is_delta_table(spark, bronze_path):
        existing = spark.read.format("delta").load(bronze_path)
        already_ingested = {r["_source_file"] for r in existing.select("_source_file").distinct().collect()}

    df_new = df_all.filter(~F.col("_source_file").isin(already_ingested)) if already_ingested else df_all
    new_count = df_new.count()
    if new_count == 0:
        log.info("[%s] already up to date, nothing new to ingest", source_name)
        return 0

    df_bronze = df_new.withColumn("_ingest_ts", F.current_timestamp()).withColumn("_ingest_date", F.current_date())

    df_bronze.write.format("delta").mode("append").option("mergeSchema", "true").partitionBy("_ingest_date").save(
        bronze_path
    )
    log.info("[%s] appended %d new rows to bronze (%s)", source_name, new_count, bronze_path)
    return new_count


def _is_delta_table(spark, path: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def run(spark) -> None:
    ingest_source(spark, "customers", RAW_CUSTOMERS_DIR, BRONZE_CUSTOMERS, CUSTOMERS_SCHEMA)
    ingest_source(spark, "products", RAW_PRODUCTS_DIR, BRONZE_PRODUCTS, PRODUCTS_SCHEMA)
    ingest_source(spark, "orders", RAW_ORDERS_DIR, BRONZE_ORDERS, ORDERS_SCHEMA)


if __name__ == "__main__":
    spark = get_spark("bronze-ingest")
    try:
        run(spark)
    finally:
        spark.stop()
