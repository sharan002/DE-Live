"""Orchestrator: runs bronze -> silver -> gold in one Spark session.

This is a deliberately simple stand-in for a real orchestrator (Airflow,
Dagster, Databricks Workflows, ...): sequential stages, a shared logger,
fail-fast on error, and a summary at the end. The concept - not the tool -
is what matters for learning: stages run in dependency order, each stage
is independently re-runnable, and a failure in one stage stops the run
before it can pollute the next layer with incomplete data.

Run directly:
    python -m src.run_pipeline
"""

import time

from src import bronze_ingest, gold_aggregate, silver_transform
from src.config import GOLD_CUSTOMER_LTV, GOLD_DAILY_REVENUE, GOLD_DIM_CUSTOMER, GOLD_DIM_PRODUCT, GOLD_FACT_ORDERS
from src.utils.logger import get_logger
from src.utils.spark_session import get_spark

log = get_logger("run_pipeline")

STAGES = [
    ("BRONZE", bronze_ingest.run),
    ("SILVER", silver_transform.run),
    ("GOLD", gold_aggregate.run),
]


def main() -> None:
    spark = get_spark("medallion-pipeline")
    total_start = time.time()
    try:
        for stage_name, stage_fn in STAGES:
            log.info("=" * 60)
            log.info("STAGE START: %s", stage_name)
            start = time.time()
            try:
                stage_fn(spark)
            except Exception:
                log.exception("STAGE FAILED: %s - stopping pipeline", stage_name)
                raise
            log.info("STAGE DONE: %s (%.1fs)", stage_name, time.time() - start)

        log.info("=" * 60)
        log.info("PIPELINE COMPLETE in %.1fs", time.time() - total_start)
        _print_summary(spark)
    finally:
        spark.stop()


def _print_summary(spark) -> None:
    log.info("Gold layer row counts:")
    for label, path in (
        ("dim_customer", GOLD_DIM_CUSTOMER),
        ("dim_product", GOLD_DIM_PRODUCT),
        ("fact_orders", GOLD_FACT_ORDERS),
        ("daily_revenue_by_category", GOLD_DAILY_REVENUE),
        ("customer_ltv", GOLD_CUSTOMER_LTV),
    ):
        count = spark.read.format("delta").load(path).count()
        log.info("  %-28s %d rows", label, count)


if __name__ == "__main__":
    main()
