"""Writes a prepared batch into its Bronze Delta table and reports Delta operation metrics.

Write modes (MOHESR nb_ingest_from_adls_to_bronze, plus merge):
  overwrite          full replace (schema options from the drift policy)
  append             insert-only increments and new files
  merge              upsert on primary_keys; latest row per key by _mdif_watermark; matched rows are
                     only rewritten when _record_hash changed
  replace_partition  replaceWhere on _source_database (dynamic DBs) or dataset.partition_key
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


def default_cluster_by(ds: DatasetConfig) -> list[str]:
    if ds.cluster_by:
        return list(ds.cluster_by)
    if ds.primary_keys:
        return list(ds.primary_keys[:4])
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
                replace_key: str | None = None, merge_only_changed: bool = True) -> WriteMetrics:
    """Write one prepared (audited, drift-handled) batch. _mdif_watermark is dropped here."""
    opts = dict(write_options or {})
    exists = table_exists(spark, fq_table)

    if write_mode == WriteMode.MERGE:
        if not ds.primary_keys:
            raise MdifConfigError(f"MdifConfigError: merge on '{ds.dataset_id}' needs primary_keys")
        df = dedupe_latest(df, ds.primary_keys)
    if WATERMARK_COL in df.columns:
        df = df.drop(WATERMARK_COL)

    if not exists:
        # first load creates the table, clustered, whatever the configured mode
        df.write.format("delta").mode("overwrite").clusterBy(*default_cluster_by(ds)).saveAsTable(fq_table)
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
        merge_into(spark, df, fq_table, ds.primary_keys, evolve="mergeSchema" in opts, only_changed=merge_only_changed)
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
