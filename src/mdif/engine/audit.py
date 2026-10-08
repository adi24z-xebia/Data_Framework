"""Audit columns stamped on every Bronze row, and source column-name sanitising.

Audit columns (all start with '_' so they never collide with business columns):
  _ingested_at, _ingest_date, _batch_id, _execution_id, _load_type, _source_system_code,
  _source_object, _source_database (dynamic sources), _record_hash (SHA-256 of business columns)
Files datasets also carry _source_file and _file_modification_time from the connector.
"""

from __future__ import annotations

import re
from typing import Any

AUDIT_COLUMNS = (
    "_ingested_at", "_ingest_date", "_batch_id", "_execution_id", "_load_type",
    "_source_system_code", "_source_object", "_source_database", "_record_hash",
)
CONNECTOR_META_COLUMNS = ("_source_file", "_file_modification_time", "_rescued_data")
LANDING_COLUMNS = ("_landing_execution_id", "_landing_batch_id", "_landed_at")
FRAMEWORK_COLUMNS = set(AUDIT_COLUMNS) | set(CONNECTOR_META_COLUMNS) | set(LANDING_COLUMNS)

# Characters Parquet / Delta (without column mapping) reject in column names.
_INVALID = re.compile(r"[ ,;{}()\n\t=]+")


def sanitize_name(name: str) -> str:
    """Replace only characters Parquet rejects; leading '_' is kept (framework columns rely on it)."""
    stripped = name.strip()
    if not _INVALID.search(stripped):
        return stripped or "col"
    clean = _INVALID.sub("_", stripped).rstrip("_")
    return clean or "col"


def sanitize_columns(df: Any) -> tuple[Any, dict[str, str]]:
    """Rename columns Parquet cannot store ('Order Date' -> 'Order_Date'); de-duplicate clashes.

    Returns the DataFrame and {original: new} for renamed columns, which goes in the manifest.
    """
    seen: dict[str, int] = {}
    renames: dict[str, str] = {}
    new_names = []
    for col in df.columns:
        new = sanitize_name(col)
        key = new.lower()
        if key in seen:
            seen[key] += 1
            new = f"{new}_{seen[key]}"
        else:
            seen[key] = 0
        if new != col:
            renames[col] = new
        new_names.append(new)
    return (df.toDF(*new_names) if renames else df), renames


def business_columns(columns: list[str]) -> list[str]:
    return [c for c in columns if c not in FRAMEWORK_COLUMNS and not c.startswith("_mdif_")]


def hash_columns(df: Any, columns: list[str]) -> Any:
    """SHA-256 over the given columns as text (NULL != ''); a NULL literal when the list is empty."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    simple = (T.StringType, T.NumericType, T.BooleanType, T.DateType, T.TimestampType, T.BinaryType)
    dtypes = {f.name: f.dataType for f in df.schema.fields}
    parts = []
    for c in columns:
        col = F.col(f"`{c}`")
        as_text = col.cast("string") if isinstance(dtypes[c], simple) else F.to_json(col)
        if isinstance(dtypes[c], T.BinaryType):
            as_text = F.hex(col)
        parts.append(F.coalesce(as_text, F.lit("\u2400")))   # visible NULL marker so NULL != ''
    return F.sha2(F.concat_ws("\u241f", *parts), 256) if parts else F.lit(None).cast("string")


def add_audit_columns(df: Any, *, batch_id: str, execution_id: str, load_type: str, source_system_code: str,
                      source_object: str, source_database: str | None) -> Any:
    from pyspark.sql import functions as F

    record_hash = hash_columns(df, business_columns(df.columns))

    return (df
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_ingest_date", F.current_date())
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_execution_id", F.lit(execution_id))
            .withColumn("_load_type", F.lit(str(load_type)))
            .withColumn("_source_system_code", F.lit(source_system_code))
            .withColumn("_source_object", F.lit(source_object))
            .withColumn("_source_database", F.lit(source_database).cast("string"))
            .withColumn("_record_hash", record_hash))
