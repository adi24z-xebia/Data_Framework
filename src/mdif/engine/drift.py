"""Schema drift between an incoming batch and the existing Bronze table.

Policy per dataset.schema_drift_action (MOHESR default WARN):
  WARN    new columns are added (mergeSchema); a changed type is try_cast to the table's type;
          a missing column is left NULL. Every change goes to ctl.schema_change_log.
  EVOLVE  like WARN, but a changed type on a FULL overwrite replaces the table schema
          (overwriteSchema); on an incremental load it fails with SCHEMA (needs a full load).
  FAIL    any change fails the dataset with category SCHEMA.
  IGNORE  new columns are dropped, changed types try_cast, missing columns NULL; logged as ignored.
expected_column_count, when set, is checked against the business columns of the batch.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from mdif.config.enums import LoadType, SchemaDriftAction, WriteMode
from mdif.engine.audit import AUDIT_COLUMNS, business_columns


class SchemaDriftError(RuntimeError):
    """Message always contains 'SchemaDriftError' so the classifier files it under SCHEMA."""


@dataclass
class DriftResult:
    df: Any
    changes: list[dict[str, Any]] = field(default_factory=list)
    action_taken: str = "none"
    write_options: dict[str, str] = field(default_factory=dict)

    @property
    def has_changes(self) -> bool:
        return bool(self.changes)


def _types(schema: Any) -> dict[str, str]:
    return {f.name: f.dataType.simpleString() for f in schema.fields}


def compare(source_schema: Any, target_schema: Any | None) -> list[dict[str, Any]]:
    """Column-level differences, ignoring audit and _mdif_ columns. Case-insensitive like Delta."""
    if target_schema is None:
        return []
    ignore = set(AUDIT_COLUMNS)
    src = {k: v for k, v in _types(source_schema).items() if k not in ignore and not k.startswith("_mdif_")}
    tgt = {k: v for k, v in _types(target_schema).items() if k not in ignore}
    src_l = {k.lower(): (k, v) for k, v in src.items()}
    tgt_l = {k.lower(): (k, v) for k, v in tgt.items()}
    changes = []
    for key, (name, typ) in src_l.items():
        if key not in tgt_l:
            changes.append({"change_type": "added", "column_name": name, "old_type": None, "new_type": typ})
        else:
            old = tgt_l[key][1]
            if old != typ and typ != "void":
                changes.append({"change_type": "type_changed", "column_name": name, "old_type": old, "new_type": typ})
    for key, (name, typ) in tgt_l.items():
        if key not in src_l:
            changes.append({"change_type": "removed", "column_name": name, "old_type": typ, "new_type": None})
    return changes


def apply_drift_policy(df: Any, target_schema: Any | None, action: SchemaDriftAction, write_mode: WriteMode,
                       effective_load_type: LoadType, expected_column_count: int | None = None) -> DriftResult:
    from pyspark.sql import functions as F

    changes = compare(df.schema, target_schema)
    biz = business_columns(df.columns)
    if expected_column_count and len(biz) != expected_column_count:
        changes.append({"change_type": "column_count", "column_name": None,
                        "old_type": str(expected_column_count), "new_type": str(len(biz))})

    opts = {"mergeSchema": "true"}
    if not changes:
        return DriftResult(df, [], "none", opts)

    if action == SchemaDriftAction.FAIL:
        summary = ", ".join(f"{c['change_type']}:{c['column_name']}" for c in changes)
        raise SchemaDriftError(f"SchemaDriftError: schema_drift_action=FAIL and the source changed ({summary})")

    tgt_types = _types(target_schema) if target_schema is not None else {}
    tgt_by_lower = {k.lower(): k for k in tgt_types}
    type_changes = [c for c in changes if c["change_type"] == "type_changed"]

    if action == SchemaDriftAction.EVOLVE and type_changes:
        if effective_load_type == LoadType.FULL and write_mode == WriteMode.OVERWRITE:
            return DriftResult(df, changes, "overwrite_schema", {"overwriteSchema": "true"})
        cols = ", ".join(c["column_name"] for c in type_changes)
        raise SchemaDriftError(
            f"SchemaDriftError: column type changed ({cols}); EVOLVE can only replace types on a FULL overwrite. "
            f"Run with load_mode=full or set force_full_load once."
        )

    out = df
    for c in type_changes:  # WARN and IGNORE keep the table's type
        tgt_name = tgt_by_lower[c["column_name"].lower()]
        out = out.withColumn(c["column_name"], F.expr(f"try_cast(`{c['column_name']}` AS {tgt_types[tgt_name]})"))

    if action == SchemaDriftAction.IGNORE:
        added = [c["column_name"] for c in changes if c["change_type"] == "added"]
        if added:
            out = out.drop(*added)
        return DriftResult(out, changes, "ignored", {})

    return DriftResult(out, changes, "merged" if any(c["change_type"] == "added" for c in changes) else "cast_to_target",
                       opts)
