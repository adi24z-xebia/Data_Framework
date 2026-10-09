"""Writes a prepared batch into its Bronze Delta table and reports Delta operation metrics.

Write modes (MOHESR nb_ingest_from_adls_to_bronze, plus merge):
  overwrite          full replace (schema options from the drift policy)
  append             insert-only increments and new files
  merge              upsert on primary_keys; latest row per key by _mdif_watermark; matched rows are
                     only rewritten when _record_hash changed
  replace_partition  replaceWhere on _source_database (dynamic DBs) or dataset.partition_key

Silver can also use scd2_merge (dataset.silver_load_type = scd2): history kept with _valid_from, _valid_to and
_is_current; a key gets a new version only when its change hash differs from its current version.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from mdif.config.enums import WriteMode
from mdif.config.models import DatasetConfig
from mdif.connectors.base import WATERMARK_COL
from mdif.logging.error_classifier import MdifConfigError
from mdif.utils.sql import quote_ident, sql_literal

MAX_REPLACE_VALUES = 1000


@dataclass
class WriteMetrics:
    operation: str
    rows_written: int = 0
    rows_updated: int = 0
    rows_deleted: int = 0
    table_version: int | None = None
    created_table: bool = False
    raw: dict[str, Any] = field(default_factory=dict)


def table_exists(spark: Any, fq_table: str) -> bool:
    return bool(spark.catalog.tableExists(fq_table))


def target_schema(spark: Any, fq_table: str) -> Any | None:
    return spark.table(fq_table).schema if table_exists(spark, fq_table) else None


def default_cluster_by(ds: DatasetConfig, keys: list[str] | None = None) -> list[str]:
    """cluster_by, else the first 4 keys (keys overrides primary_keys, e.g. Silver keys), else _ingest_date."""
    if ds.cluster_by:
        return list(ds.cluster_by)
    keys = list(keys) if keys else list(ds.primary_keys)
    if keys:
        return keys[:4]
    return ["_ingest_date"]


def dedupe_latest(df: Any, keys: list[str]) -> Any:
    """One row per key: highest _mdif_watermark, then latest _ingested_at."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    order = []
    if WATERMARK_COL in df.columns:
        order.append(F.col(WATERMARK_COL).desc_nulls_last())
    if "_source_file" in df.columns:
        order.append(F.col("_source_file").desc_nulls_last())
    order.append(F.col("_ingested_at").desc())
    w = Window.partitionBy(*[F.col(f"`{k}`") for k in keys]).orderBy(*order)
    return df.withColumn("_mdif_rn", F.row_number().over(w)).where("_mdif_rn = 1").drop("_mdif_rn")


def _last_metrics(spark: Any, fq_table: str, operation: str, created: bool) -> WriteMetrics:
    from delta.tables import DeltaTable

    row = DeltaTable.forName(spark, fq_table).history(1).select("version", "operation", "operationMetrics").collect()[0]
    m = {k: v for k, v in (row["operationMetrics"] or {}).items()}

    def n(*keys: str) -> int:
        return sum(int(m.get(k) or 0) for k in keys)

    if row["operation"] == "MERGE":
        written, updated, deleted = n("numTargetRowsInserted"), n("numTargetRowsUpdated"), n("numTargetRowsDeleted")
    else:
        written, updated, deleted = n("numOutputRows"), 0, n("numDeletedRows")
    return WriteMetrics(operation, written, updated, deleted, int(row["version"]), created, m)


def write_batch(spark: Any, df: Any, fq_table: str, ds: DatasetConfig, write_mode: WriteMode,
                write_options: dict[str, str] | None = None, replace_values: list[Any] | None = None,
                replace_key: str | None = None, merge_only_changed: bool = True,
                keys: list[str] | None = None) -> WriteMetrics:
    """Write one prepared (audited, drift-handled) batch. _mdif_watermark is dropped here.

    keys overrides ds.primary_keys for merge and clustering (Silver merges on silver_keys).
    """
    opts = dict(write_options or {})
    exists = table_exists(spark, fq_table)
    keys = list(keys) if keys else list(ds.primary_keys)

    if write_mode == WriteMode.MERGE:
        if not keys:
            raise MdifConfigError(f"MdifConfigError: merge on '{ds.dataset_id}' needs primary_keys")
        df = dedupe_latest(df, keys)
    if WATERMARK_COL in df.columns:
        df = df.drop(WATERMARK_COL)

    if not exists:
        # first load creates the table, clustered, whatever the configured mode
        df.write.format("delta").mode("overwrite").clusterBy(*default_cluster_by(ds, keys)).saveAsTable(fq_table)
        return _last_metrics(spark, fq_table, f"create({write_mode})", created=True)

    if write_mode == WriteMode.OVERWRITE:
        w = df.write.format("delta").mode("overwrite")
        for k, v in opts.items():
            w = w.option(k, v)
        w.saveAsTable(fq_table)
    elif write_mode == WriteMode.APPEND:
        w = df.write.format("delta").mode("append")
        for k, v in opts.items():
            if k != "overwriteSchema":
                w = w.option(k, v)
        w.saveAsTable(fq_table)
    elif write_mode == WriteMode.REPLACE_PARTITION:
        key = replace_key or ds.partition_key or "_source_database"
        values = replace_values if replace_values is not None else \
            [r[0] for r in df.select(f"`{key}`").distinct().limit(MAX_REPLACE_VALUES + 1).collect()]
        if len(values) > MAX_REPLACE_VALUES:
            raise MdifConfigError(f"MdifConfigError: replace_partition on '{key}' touches over {MAX_REPLACE_VALUES} values")
        if not values:
            return WriteMetrics("replace_partition(noop)")
        in_list = ", ".join(sql_literal(v) for v in values)
        w = df.write.format("delta").mode("overwrite").option("replaceWhere", f"{quote_ident(key)} IN ({in_list})")
        if "mergeSchema" in opts:
            w = w.option("mergeSchema", opts["mergeSchema"])
        w.saveAsTable(fq_table)
    elif write_mode == WriteMode.MERGE:
        merge_into(spark, df, fq_table, keys, evolve="mergeSchema" in opts, only_changed=merge_only_changed)
    else:  # pragma: no cover
        raise MdifConfigError(f"MdifConfigError: unknown write_mode {write_mode}")
    return _last_metrics(spark, fq_table, str(write_mode), created=False)


def merge_into(spark: Any, df: Any, fq_table: str, keys: list[str], evolve: bool = True,
               only_changed: bool = True) -> None:
    from delta.tables import DeltaTable

    cond = " AND ".join(f"t.{quote_ident(k)} <=> s.{quote_ident(k)}" for k in keys)
    builder = DeltaTable.forName(spark, fq_table).alias("t").merge(df.alias("s"), cond)
    if evolve and hasattr(builder, "withSchemaEvolution"):
        builder = builder.withSchemaEvolution()
    builder = (builder.whenMatchedUpdateAll(condition="NOT (t._record_hash <=> s._record_hash)")
               if only_changed else builder.whenMatchedUpdateAll())
    builder.whenNotMatchedInsertAll().execute()


def delete_keys(spark: Any, fq_table: str, keys_df: Any, keys: list[str]) -> int:
    """Remove rows whose keys appear in keys_df (quarantine + merge: a key that now fails leaves Silver)."""
    from delta.tables import DeltaTable

    if not table_exists(spark, fq_table):
        return 0
    cond = " AND ".join(f"t.{quote_ident(k)} <=> s.{quote_ident(k)}" for k in keys)
    DeltaTable.forName(spark, fq_table).alias("t").merge(
        keys_df.select(*[f"`{k}`" for k in keys]).dropDuplicates().alias("s"), cond
    ).whenMatchedDelete().execute()
    return _last_metrics(spark, fq_table, "delete_keys", False).rows_deleted


# ---------------------------------------------------------------------------- SCD Type 2 (Silver)
SCD2_COLUMNS = ("_valid_from", "_valid_to", "_is_current")
SCD_HASH_COL = "_scd_hash"


def scd2_prepare(df: Any, keys: list[str], track_columns: list[str] | None = None) -> tuple[Any, str]:
    """Latest row per key with _valid_from / _valid_to / _is_current, and the name of the change-hash column.

    Change hash: _record_hash (every Bronze business column), or _scd_hash over track_columns.
    _valid_from is the row's Bronze _ingested_at.
    """
    from pyspark.sql import functions as F

    from mdif.engine.audit import hash_columns

    if track_columns:
        missing = [c for c in track_columns if c not in df.columns]
        if missing:
            raise MdifConfigError(f"MdifConfigError: scd2_track_columns {missing} are not in the batch")
        df = df.withColumn(SCD_HASH_COL, hash_columns(df, list(track_columns)))
        hash_col = SCD_HASH_COL
    else:
        hash_col = "_record_hash"
    df = dedupe_latest(df, keys)
    if WATERMARK_COL in df.columns:
        df = df.drop(WATERMARK_COL)
    valid_from = F.col("_ingested_at") if "_ingested_at" in df.columns else F.current_timestamp()
    df = (df.drop(*[c for c in SCD2_COLUMNS if c in df.columns])
            .withColumn("_valid_from", valid_from)
            .withColumn("_valid_to", F.lit(None).cast("timestamp"))
            .withColumn("_is_current", F.lit(True)))
    return df, hash_col


def scd2_new_versions(prepared: Any, target: Any, keys: list[str], hash_col: str) -> Any:
    """Rows of the prepared batch that need a new version: no current target row with the same key and hash."""
    from pyspark.sql import functions as F

    current = (target.where(F.col("_is_current"))
               .select(*[F.col(f"`{k}`").alias(f"_cur_{i}") for i, k in enumerate(keys)],
                       (F.col(f"`{hash_col}`") if hash_col in target.columns else F.lit(None).cast("string"))
                       .alias("_cur_hash")))
    cond = F.col(f"`{hash_col}`").eqNullSafe(F.col("_cur_hash"))
    for i, k in enumerate(keys):
        cond = cond & F.col(f"`{k}`").eqNullSafe(F.col(f"_cur_{i}"))
    return prepared.join(current, cond, "left_anti")


def adopt_scd2_table(spark: Any, fq_table: str, hash_col: str) -> list[str]:
    """Turn an existing (append / merge) Silver table into an SCD2 one, once.

    Adds the missing SCD2 columns; existing rows become current versions valid from their _ingested_at. A
    missing _scd_hash column is added empty, so the next run opens one new version per key (a one-time cost).
    """
    cols = set(spark.table(fq_table).columns)
    add = [c for c in SCD2_COLUMNS if c not in cols]
    if hash_col not in cols:
        add.append(hash_col)
    if not add:
        return []
    types = {"_valid_from": "TIMESTAMP", "_valid_to": "TIMESTAMP", "_is_current": "BOOLEAN"}
    spark.sql(f"ALTER TABLE {fq_table} ADD COLUMNS ("
              + ", ".join(f"{quote_ident(c)} {types.get(c, 'STRING')}" for c in add) + ")")
    if "_is_current" in add:
        since = "_ingested_at" if "_ingested_at" in cols else "current_timestamp()"
        spark.sql(f"UPDATE {fq_table} SET _is_current = true, _valid_from = {since}")
    return add


def scd2_merge(spark: Any, df: Any, fq_table: str, ds: DatasetConfig, keys: list[str],
               track_columns: list[str] | None = None, evolve: bool = True) -> WriteMetrics:
    """SCD Type 2 into fq_table on keys. One run adds at most one version per key (latest row of the batch).

    Two Delta commits:
      1. MERGE closes the current version of every key whose hash changed
         (_is_current = false, _valid_to = the new row's _valid_from).
      2. APPEND the new versions (scd2_new_versions: new keys and the keys closed in 1).
    A failure between 1 and 2 heals on the next run: closed keys have no current version, so 2 adds them.
    Keys missing from the batch keep their current version (deletes are not detected).
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not keys:
        raise MdifConfigError(f"MdifConfigError: scd2 on '{ds.dataset_id}' needs silver_keys or primary_keys")
    prepared, hash_col = scd2_prepare(df, keys, track_columns)

    if not table_exists(spark, fq_table):
        (prepared.write.format("delta").mode("overwrite").clusterBy(*default_cluster_by(ds, keys))
         .saveAsTable(fq_table))
        return _last_metrics(spark, fq_table, "create(scd2)", created=True)

    adopt_scd2_table(spark, fq_table, hash_col)
    on_keys = " AND ".join(f"t.{quote_ident(k)} <=> s.{quote_ident(k)}" for k in keys)
    h = quote_ident(hash_col)
    changes = prepared.select(*[F.col(f"`{k}`") for k in keys], F.col(f"`{hash_col}`"), F.col("_valid_from"))
    (DeltaTable.forName(spark, fq_table).alias("t")
     .merge(changes.alias("s"), f"{on_keys} AND t._is_current = true")
     .whenMatchedUpdate(condition=f"NOT (t.{h} <=> s.{h})",
                        set={"_is_current": "false", "_valid_to": "s._valid_from"})
     .execute())
    closed = _last_metrics(spark, fq_table, "scd2_close", created=False).rows_updated

    w = scd2_new_versions(prepared, spark.table(fq_table), keys, hash_col).write.format("delta").mode("append")
    if evolve:
        w = w.option("mergeSchema", "true")
    w.saveAsTable(fq_table)
    metrics = _last_metrics(spark, fq_table, "scd2", created=False)
    metrics.rows_updated = closed
    return metrics


def close_current(spark: Any, fq_table: str, keys_df: Any, keys: list[str]) -> int:
    """SCD2 counterpart of delete_keys: end the current version of each key in keys_df (it fails DQ now)."""
    from delta.tables import DeltaTable

    if not table_exists(spark, fq_table):
        return 0
    cond = " AND ".join(f"t.{quote_ident(k)} <=> s.{quote_ident(k)}" for k in keys)
    DeltaTable.forName(spark, fq_table).alias("t").merge(
        keys_df.select(*[f"`{k}`" for k in keys]).dropDuplicates().alias("s"), f"{cond} AND t._is_current = true"
    ).whenMatchedUpdate(set={"_is_current": "false", "_valid_to": "current_timestamp()"}).execute()
    return _last_metrics(spark, fq_table, "close_current", False).rows_updated
