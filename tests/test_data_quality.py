from pathlib import Path

from pyspark.sql import Row

from src import data_quality as dq


def test_check_not_null_quarantines_bad_rows(spark, tmp_delta_dir, monkeypatch):
    monkeypatch.setattr(dq, "QUARANTINE_DIR", Path(tmp_delta_dir))
    df = spark.createDataFrame([Row(id="1", name="a"), Row(id="", name="b"), Row(id=None, name="c")])

    clean = dq.check_not_null(df, ["id"], "unit_test_customers")

    assert clean.count() == 1
    assert clean.collect()[0]["id"] == "1"


def test_check_positive_quarantines_non_positive(spark, tmp_delta_dir, monkeypatch):
    monkeypatch.setattr(dq, "QUARANTINE_DIR", Path(tmp_delta_dir))
    df = spark.createDataFrame([Row(id=1, qty=5), Row(id=2, qty=-1), Row(id=3, qty=0)])

    clean = dq.check_positive(df, "qty", "unit_test_orders")

    assert [r["id"] for r in clean.collect()] == [1]


def test_drop_duplicates_keep_latest(spark):
    df = spark.createDataFrame(
        [
            Row(id=1, val="old", ts="2026-01-01"),
            Row(id=1, val="new", ts="2026-01-02"),
            Row(id=2, val="only", ts="2026-01-01"),
        ]
    )

    result = dq.drop_duplicates_keep_latest(df, ["id"], "ts")

    rows = {r["id"]: r["val"] for r in result.collect()}
    assert rows == {1: "new", 2: "only"}
