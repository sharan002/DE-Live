"""Reusable data-quality gate used between bronze and silver.

Bad records are never silently dropped: they are written to a quarantine
Delta table (with a `_dq_reason` column) so they can be inspected and
replayed later. Good records pass through untouched.
"""

from pyspark.sql import DataFrame, functions as F

from src.config import QUARANTINE_DIR
from src.utils.logger import get_logger

log = get_logger("data_quality")


def _quarantine(bad_df: DataFrame, table_name: str) -> None:
    if bad_df.take(1):
        path = str(QUARANTINE_DIR / table_name)
        bad_df.write.format("delta").mode("append").option("mergeSchema", "true").save(path)


def check_not_null(df: DataFrame, columns: list[str], table_name: str) -> DataFrame:
    """Splits df into (clean, rejected) based on required non-null columns."""
    null_condition = None
    for c in columns:
        cond = F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")
        null_condition = cond if null_condition is None else (null_condition | cond)

    bad = df.filter(null_condition).withColumn("_dq_reason", F.lit(f"null/blank in one of {columns}"))
    good = df.filter(~null_condition)

    bad_count = bad.count()
    if bad_count:
        log.warning("[%s] quarantining %d rows failing not-null check on %s", table_name, bad_count, columns)
        _quarantine(bad, table_name)
    return good


def check_positive(df: DataFrame, column: str, table_name: str) -> DataFrame:
    """Splits df into (clean, rejected) requiring column > 0."""
    bad = df.filter(F.col(column) <= 0).withColumn("_dq_reason", F.lit(f"{column} must be > 0"))
    good = df.filter((F.col(column) > 0) | F.col(column).isNull())

    bad_count = bad.count()
    if bad_count:
        log.warning("[%s] quarantining %d rows failing positive check on %s", table_name, bad_count, column)
        _quarantine(bad, table_name)
    return good


def drop_duplicates_keep_latest(df: DataFrame, key_cols: list[str], order_col: str) -> DataFrame:
    """De-duplicates on key_cols, keeping the row with the max order_col (e.g. latest ingest time)."""
    from pyspark.sql.window import Window

    window = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
