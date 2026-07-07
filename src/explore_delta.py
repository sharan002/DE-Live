"""A guided tour of Delta Lake features, run against the tables this
project already built. This is for learning/poking around, not part of
the pipeline itself.

Run directly (prints everything below in order):
    python -m src.explore_delta

Or open a PySpark shell and call the functions one at a time:
    venv/bin/pyspark
    >>> from src.explore_delta import *
    >>> spark = get_spark()
    >>> show_history(spark)
"""

from delta.tables import DeltaTable

from src.config import GOLD_CUSTOMER_LTV, SILVER_DIM_CUSTOMER
from src.utils.logger import get_logger
from src.utils.spark_session import get_spark

log = get_logger("explore_delta")


def show_history(spark, path: str = SILVER_DIM_CUSTOMER) -> None:
    """DESCRIBE HISTORY: every write to a Delta table is a numbered, auditable
    version - the operation, who/when, and how many rows changed."""
    log.info("---- history: %s ----", path)
    DeltaTable.forPath(spark, path).history().select(
        "version", "timestamp", "operation", "operationMetrics"
    ).show(truncate=False)


def time_travel(spark, path: str = SILVER_DIM_CUSTOMER, version: int = 0) -> None:
    """Read a Delta table exactly as it looked at an earlier version - no
    backups, no snapshots to manage, it's just metadata Delta already kept."""
    log.info("---- dim_customer AS OF version %d ----", version)
    spark.read.format("delta").option("versionAsOf", version).load(path).show(20, truncate=False)

    log.info("---- dim_customer latest version ----")
    spark.read.format("delta").load(path).show(20, truncate=False)


def schema_evolution_demo(spark, path: str = SILVER_DIM_CUSTOMER) -> None:
    """Delta enforces schema by default (a stray column fails the write).
    Passing mergeSchema=true opts in to adding new columns safely - this
    is why bronze_ingest.py and data_quality.py pass it explicitly."""
    from pyspark.sql import functions as F

    df = spark.read.format("delta").load(path).limit(1).withColumn("loyalty_tier", F.lit("demo_only"))

    log.info("---- attempting write WITHOUT mergeSchema (expected to fail) ----")
    try:
        df.write.format("delta").mode("append").save(path)
    except Exception as e:
        log.info("failed as expected: %s", str(e).splitlines()[0])

    log.info("---- writing WITH mergeSchema=true succeeds, adds loyalty_tier column ----")
    df.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
    spark.read.format("delta").load(path).show(5, truncate=False)

    log.info("cleaning up the demo row (delete where loyalty_tier = 'demo_only')")
    DeltaTable.forPath(spark, path).delete("loyalty_tier = 'demo_only'")


def optimize_and_vacuum(spark, path: str = GOLD_CUSTOMER_LTV) -> None:
    """OPTIMIZE compacts many small files into fewer large ones (faster
    reads). VACUUM removes data files no longer referenced by any *current*
    version, once they're older than the retention window - this is what
    actually reclaims disk space, and it's why you can't time-travel
    forever. Default retention is 7 days; we override it here purely so
    the demo has something to delete immediately."""
    log.info("---- OPTIMIZE %s ----", path)
    spark.sql(f"OPTIMIZE delta.`{path}`").show(truncate=False)

    log.info("---- VACUUM %s (retention lowered to 0 hours for this demo only) ----", path)
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    spark.sql(f"VACUUM delta.`{path}` RETAIN 0 HOURS").show(truncate=False)
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")


def merge_upsert_example(spark) -> None:
    """MERGE is how Delta does upserts - the same primitive silver_transform.py
    uses for dim_product and fact_orders. This is a throwaway table just to
    show the syntax in isolation."""
    from pyspark.sql import Row

    demo_path = "/tmp/delta_merge_demo"
    target = spark.createDataFrame([Row(id=1, value="a"), Row(id=2, value="b")])
    target.write.format("delta").mode("overwrite").save(demo_path)

    updates = spark.createDataFrame([Row(id=2, value="b-updated"), Row(id=3, value="c-new")])

    log.info("---- MERGE: id=2 should update, id=3 should insert ----")
    (
        DeltaTable.forPath(spark, demo_path)
        .alias("t")
        .merge(updates.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    spark.read.format("delta").load(demo_path).orderBy("id").show()


if __name__ == "__main__":
    spark = get_spark("explore-delta")
    try:
        show_history(spark)
        time_travel(spark, version=0)
        schema_evolution_demo(spark)
        merge_upsert_example(spark)
        optimize_and_vacuum(spark)
    finally:
        spark.stop()
