"""Silver shaping and SCD2 planning on local Spark (no Delta): engine.transform and writer.scd2_* helpers.

The two Delta commits in writer.scd2_merge (MERGE close + APPEND) need Databricks; what they write is
decided by scd2_prepare / scd2_new_versions, which run here.
"""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from mdif.config.enums import MaskRule  # noqa: E402
from mdif.config.models import DatasetColumn  # noqa: E402
from mdif.engine.transform import apply_columns, mask_columns  # noqa: E402
from mdif.engine.writer import SCD_HASH_COL, adopt_scd2_table, scd2_new_versions, scd2_prepare  # noqa: E402
from mdif.logging.error_classifier import MdifConfigError  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("mdif-silver-tests")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def col(source, **kw):
    return DatasetColumn(project_code="demo", dataset_id="d", source_column=source, **kw)


# ------------------------------------------------------------------------------ transform
def test_apply_columns_cast_mask_rename(spark):
    df = spark.createDataFrame([("1", "alice@x.com", "4111222233334444", "12.5", "x", "h1"),
                                ("bad", None, "12", "n/a", "y", "h2")],
                               "id STRING, email STRING, card STRING, amount STRING, keep STRING, _record_hash STRING")
    res = apply_columns(df, [col("id", cast_type="bigint", target_column="customer_id"),
                             col("email", mask_rule="hash", target_column="email_address"),
                             col("card", mask_rule="last4"),
                             col("amount", cast_type="decimal(10,2)"), col("missing_col", cast_type="int")])
    assert res.df.columns == ["customer_id", "email_address", "card", "amount", "keep", "_record_hash"]
    unmasked = res.df.orderBy("keep").collect()                          # what DQ sees: real values
    assert unmasked[0]["email_address"] == "alice@x.com"
    assert res.masks == {"email_address": MaskRule.HASH, "card": MaskRule.LAST4}

    rows = mask_columns(res.df, res.masks).orderBy("keep").collect()    # what gets written
    assert [r["customer_id"] for r in rows] == [1, None]                 # try_cast: bad value -> NULL
    assert len(rows[0]["email_address"]) == 64 and rows[1]["email_address"] is None
    assert [r["card"] for r in rows] == ["************4444", "**"]
    assert str(rows[0]["amount"]) == "12.50" and rows[1]["amount"] is None
    assert res.renames == {"id": "customer_id", "email": "email_address"} and res.missing == ["missing_col"]
    assert dict(res.df.dtypes)["customer_id"] == "bigint"


def test_apply_columns_no_config_and_guards(spark):
    df = spark.createDataFrame([("a", "b")], "a STRING, b STRING")
    assert apply_columns(df, []).df is df
    with pytest.raises(MdifConfigError, match="clashes"):
        apply_columns(df, [col("a", target_column="b")])
    with pytest.raises(MdifConfigError, match="framework column"):
        apply_columns(df.withColumn("_ingested_at", F.lit(1)), [col("_ingested_at", mask_rule="null")])


def test_apply_columns_null_and_redact_keep_types(spark):
    df = spark.createDataFrame([(5, "secret")], "n INT, s STRING")
    res = apply_columns(df, [col("n", mask_rule="null"), col("s", mask_rule="redact")])
    out = mask_columns(res.df, res.masks)
    row = out.collect()[0]
    assert row["n"] is None and dict(out.dtypes)["n"] == "int" and row["s"] == "***"


# ------------------------------------------------------------------------------ scd2
T0, T1 = datetime(2026, 10, 1), datetime(2026, 10, 2)


def batch(spark, rows):
    return spark.createDataFrame(rows, "id INT, name STRING, city STRING, _record_hash STRING, _ingested_at TIMESTAMP")


def test_scd2_prepare_dedupes_and_stamps_versions(spark):
    df = batch(spark, [(1, "a", "x", "h1", T0), (1, "a2", "x", "h1b", T1), (2, "b", "y", "h2", T0)])
    prepared, hash_col = scd2_prepare(df, ["id"])
    rows = {r["id"]: r for r in prepared.collect()}
    assert hash_col == "_record_hash" and len(rows) == 2
    assert rows[1]["name"] == "a2" and rows[1]["_valid_from"] == T1        # latest row per key wins
    assert rows[1]["_valid_to"] is None and rows[1]["_is_current"] is True

    tracked, hash_col = scd2_prepare(df, ["id"], ["city"])
    assert hash_col == SCD_HASH_COL and SCD_HASH_COL in tracked.columns
    with pytest.raises(MdifConfigError, match="scd2_track_columns"):
        scd2_prepare(df, ["id"], ["nope"])


def test_scd2_new_versions_only_for_new_or_changed_keys(spark):
    target, _ = scd2_prepare(batch(spark, [(1, "a", "x", "h1", T0), (2, "b", "y", "h2", T0),
                                           (3, "c", "z", "h3", T0)]), ["id"])
    closed_old = target.where("id = 3").withColumn("_is_current", F.lit(False))
    target = target.where("id <> 3").unionByName(closed_old)
    incoming, hash_col = scd2_prepare(batch(spark, [(1, "a", "x", "h1", T1),      # unchanged
                                                    (2, "b2", "y", "h2b", T1),    # changed
                                                    (3, "c", "z", "h3", T1),      # only a closed version
                                                    (4, "d", "w", "h4", T1)]),    # new
                                      ["id"])
    new = scd2_new_versions(incoming, target, ["id"], hash_col)
    assert sorted(r["id"] for r in new.collect()) == [2, 3, 4]


class SqlSpark:
    """Stands in for spark in adopt_scd2_table: a table with fixed columns, SQL recorded."""

    def __init__(self, columns):
        self.columns, self.sql_log = columns, []

    def table(self, name):
        return self

    def sql(self, text):
        self.sql_log.append(text)


def test_adopt_scd2_table_adds_columns_once():
    s = SqlSpark(["id", "name", "_record_hash", "_ingested_at"])
    assert adopt_scd2_table(s, "`c`.`s`.`t`", "_record_hash") == ["_valid_from", "_valid_to", "_is_current"]
    assert s.sql_log[0].startswith("ALTER TABLE `c`.`s`.`t` ADD COLUMNS (`_valid_from` TIMESTAMP")
    assert s.sql_log[1] == "UPDATE `c`.`s`.`t` SET _is_current = true, _valid_from = _ingested_at"
    tracked = SqlSpark(["id", "_valid_from", "_valid_to", "_is_current"])
    assert adopt_scd2_table(tracked, "`t`", SCD_HASH_COL) == [SCD_HASH_COL] and len(tracked.sql_log) == 1
    done = SqlSpark(["id", "_valid_from", "_valid_to", "_is_current", "_record_hash"])
    assert adopt_scd2_table(done, "`t`", "_record_hash") == [] and done.sql_log == []


def test_scd2_track_columns_ignore_untracked_changes(spark):
    t0, _ = scd2_prepare(batch(spark, [(1, "a", "x", "h1", T0)]), ["id"], ["city"])
    renamed, h = scd2_prepare(batch(spark, [(1, "a-renamed", "x", "h1b", T1)]), ["id"], ["city"])
    moved, _ = scd2_prepare(batch(spark, [(1, "a", "moved", "h1c", T1)]), ["id"], ["city"])
    assert scd2_new_versions(renamed, t0, ["id"], h).count() == 0
    assert scd2_new_versions(moved, t0, ["id"], h).count() == 1
