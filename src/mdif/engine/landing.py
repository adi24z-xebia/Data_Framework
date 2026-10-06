"""Landing zone: every extract is kept exactly as read, before Bronze touches it.

Default (landing_format = delta): one Delta table per dataset in the landing schema,
    <catalog>.<prefix>_landing.<target_table>
  every extract appended and tagged with _landing_execution_id / _landing_batch_id / _landed_at.
  Bronze reads back exactly the slice of its execution, never the source again, so Bronze can be
  rebuilt from landing for any execution. File datasets land here too (Auto Loader -> landing table).

Optional (landing_format = parquet | json): files in the landing Volume at
  raw/<source>/<object>/<yyyy>/<MM>/<dd>/<execution_id>/ with a _manifest.json.

Column names Delta / Parquet cannot store ('Order Date') are made safe once, here, and the renames
are logged in the execution details.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from mdif.config.enums import LandingFormat
from mdif.engine.audit import LANDING_COLUMNS, sanitize_columns

MANIFEST = "_manifest.json"


@dataclass
class LandedSlice:
    location: str            # landing table name or Volume path
    df: Any                  # the slice as Bronze will read it (landing columns removed)
    rows: int
    renamed_columns: dict[str, str] = field(default_factory=dict)
    carried_over: list[str] = field(default_factory=list)   # earlier executions loaded again (see stream_to_landing)


def _tag(df: Any, execution_id: str, batch_id: str) -> Any:
    from pyspark.sql import functions as F

    return (df.withColumn("_landing_execution_id", F.lit(execution_id))
              .withColumn("_landing_batch_id", F.lit(batch_id))
              .withColumn("_landed_at", F.current_timestamp()))


def read_slice(spark: Any, fq_table: str, execution_id: str | list[str]) -> Any:
    """The landing rows of one execution (or several), as Bronze reads them."""
    from pyspark.sql import functions as F

    ids = [execution_id] if isinstance(execution_id, str) else list(execution_id)
    return spark.table(fq_table).where(F.col("_landing_execution_id").isin(*ids)).drop(*LANDING_COLUMNS)


def landing_execution_ids(spark: Any, fq_table: str) -> set[str]:
    """Every execution that has rows in a landing table."""
    if not spark.catalog.tableExists(fq_table):
        return set()
    return {r[0] for r in spark.table(fq_table).select("_landing_execution_id").distinct().collect() if r[0]}


def land_to_table(spark: Any, df: Any, fq_table: str, execution_id: str, batch_id: str) -> LandedSlice:
    """Append one extract to the dataset's landing table and return it as Bronze will read it."""
    df, renames = sanitize_columns(df)
    tagged = _tag(df, execution_id, batch_id)
    if spark.catalog.tableExists(fq_table):
        tagged.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(fq_table)
    else:
        tagged.write.format("delta").mode("append").clusterBy("_landing_execution_id").saveAsTable(fq_table)
    landed = read_slice(spark, fq_table, execution_id)
    return LandedSlice(fq_table, landed, landed.count(), renames)


def stream_to_landing(spark: Any, stream_df: Any, fq_table: str, checkpoint: str, execution_id: str,
                      batch_id: str, carry_over: Callable[[], list[str]] | None = None) -> LandedSlice:
    """Auto Loader (or any stream): everything available now goes to the landing table, then stop.

    The stream checkpoint marks files as processed once they are in landing, so rows landed by an
    earlier execution whose Bronze write then failed would never come back. carry_over returns those
    executions; their slices are loaded together with this one.
    """
    stream_df, renames = sanitize_columns(stream_df)
    query = (_tag(stream_df, execution_id, batch_id).writeStream
             .option("checkpointLocation", checkpoint).option("mergeSchema", "true")
             .trigger(availableNow=True).format("delta").outputMode("append").toTable(fq_table))
    query.awaitTermination()
    if not spark.catalog.tableExists(fq_table):          # nothing arrived on the very first run
        return LandedSlice(fq_table, None, 0, renames)
    earlier = [e for e in (carry_over() if carry_over else []) if e != execution_id]
    landed = read_slice(spark, fq_table, [execution_id, *earlier])
    return LandedSlice(fq_table, landed, landed.count(), renames, earlier)


def land_to_volume(spark: Any, df: Any, path: str, fmt: LandingFormat, manifest: dict[str, Any]) -> LandedSlice:
    """landing_format parquet/json: files in the landing Volume plus a manifest."""
    df, renames = sanitize_columns(df)
    spark_fmt = "parquet" if fmt == LandingFormat.PARQUET else "json"
    df.write.mode("overwrite").format(spark_fmt).save(path)
    reader = spark.read.format(spark_fmt)
    if spark_fmt == "json":
        reader = reader.schema(df.schema)  # keep source types; JSON inference would lose them
    landed = reader.load(path)
    rows = landed.count()
    write_manifest(path, {
        **manifest, "format": spark_fmt, "rows": rows,
        "columns": [{"name": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields],
        "renamed_columns": renames, "written_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    return LandedSlice(path, landed, rows, renames)


# kept for callers of the 0.4 API
land_batch = land_to_volume


def write_manifest(path: str, manifest: dict[str, Any]) -> None:
    """Plain file write: Volume paths are POSIX-mounted on serverless. Spark skips '_' files on read."""
    if not path.startswith("/"):
        return
    os.makedirs(path, exist_ok=True)
    with open(os.path.join(path, MANIFEST), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, default=str)


def read_manifest(path: str) -> dict[str, Any] | None:
    try:
        with open(os.path.join(path, MANIFEST), encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return None
