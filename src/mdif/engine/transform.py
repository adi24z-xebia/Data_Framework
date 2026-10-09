"""Bronze -> Silver column shaping from meta.dataset_column (the blog's Silver "clean and enrich" step).

Two steps around DQ:
  apply_columns  before DQ: cast (try_cast, so a bad value becomes NULL instead of failing the batch on ANSI
                 serverless) and rename (target_column). DQ rules and silver_keys use the Silver names.
  mask_columns   after DQ, before anything is written: mask_rule (hash | redact | null | last4). DQ still sees
                 the real values (an email rule can check an email), while Silver, quarantine and
                 dq.failure_sample only ever hold the masked value.
Configured columns missing from the batch are reported, not fatal (a file may not carry an optional column
yet). Framework columns (_ingested_at, _record_hash, ...) are never touched; _record_hash keeps hashing the
raw Bronze values, so change detection is not affected by masking.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from mdif.config.enums import MaskRule
from mdif.config.models import DatasetColumn
from mdif.logging.error_classifier import MdifConfigError


@dataclass
class TransformResult:
    df: Any
    renames: dict[str, str] = field(default_factory=dict)    # source column -> Silver column
    cast: list[str] = field(default_factory=list)
    masks: dict[str, MaskRule] = field(default_factory=dict)  # Silver column -> rule, applied by mask_columns
    missing: list[str] = field(default_factory=list)

    def summary(self) -> dict[str, Any]:
        return {"renamed": self.renames, "cast": self.cast, "masked": sorted(self.masks), "missing": self.missing}


def _ordered(columns: Sequence[DatasetColumn]) -> list[DatasetColumn]:
    return sorted(columns, key=lambda c: (c.ordinal if c.ordinal is not None else 1_000_000, c.source_column))


def apply_columns(df: Any, columns: Sequence[DatasetColumn]) -> TransformResult:
    """Cast and rename per dataset_column; records the masks for mask_columns. No columns -> df unchanged."""
    from pyspark.sql import functions as F

    out = TransformResult(df)
    if not columns:
        return out
    present = {c.lower(): c for c in df.columns}
    for spec in _ordered(columns):
        actual = present.get(spec.source_column.lower())
        if actual is None:
            out.missing.append(spec.source_column)
            continue
        if actual.startswith("_"):
            raise MdifConfigError(f"MdifConfigError: dataset_column '{spec.source_column}' is a framework column")
        if spec.cast_type:
            out.df = out.df.withColumn(actual, F.col(f"`{actual}`").try_cast(spec.cast_type))
            out.cast.append(actual)
        final = actual
        if spec.target_column and spec.target_column != actual:
            clash = present.get(spec.target_column.lower())
            if clash is not None and clash != actual:
                raise MdifConfigError(f"MdifConfigError: renaming '{actual}' to '{spec.target_column}' clashes "
                                      f"with an existing column")
            out.renames[actual] = final = spec.target_column
        if spec.mask_rule:
            out.masks[final] = spec.mask_rule
    if out.renames:
        out.df = out.df.withColumnsRenamed(out.renames)
    return out


def mask_expr(col: Any, rule: MaskRule, data_type: Any) -> Any:
    from pyspark.sql import functions as F

    text = col.cast("string")
    if rule == MaskRule.HASH:
        return F.sha2(text, 256)
    if rule == MaskRule.REDACT:
        return F.when(col.isNull(), F.lit(None).cast("string")).otherwise(F.lit("***"))
    if rule == MaskRule.NULL:
        return F.lit(None).cast(data_type)
    if rule == MaskRule.LAST4:
        n = F.length(text)
        return F.when(n <= 4, F.repeat(F.lit("*"), n)).otherwise(
            F.concat(F.repeat(F.lit("*"), n - 4), F.substring(text, -4, 4)))
    raise MdifConfigError(f"MdifConfigError: unknown mask_rule {rule}")  # pragma: no cover


def mask_columns(df: Any, masks: dict[str, MaskRule]) -> Any:
    """Apply the masks apply_columns recorded (by Silver column name) to whatever is about to be written."""
    from pyspark.sql import functions as F

    for name, rule in masks.items():
        if name in df.columns:
            df = df.withColumn(name, mask_expr(F.col(f"`{name}`"), rule, df.schema[name].dataType))
    return df
