"""Decides how each dataset loads in this run (MOHESR usp_get_tables_to_process rules).

Effective load type:
  STREAM stays STREAM.
  FULL when: load_mode=full, force_full_load, an INCREMENTAL dataset has no committed watermark and
  no initial_watermark (first run), or a dynamic source's resolved database changed.
  Otherwise the configured type. load_mode=reload keeps INCREMENTAL but reads a window and never
  moves the watermark.

Write mode:
  FULL on a dynamic-database source -> replace_partition on _source_database (never wipe other DBs)
  FULL otherwise                    -> overwrite (also cleans deletes for merge datasets)
  INCREMENTAL / STREAM              -> the dataset's write_mode
  reload                            -> merge if primary_keys, else the dataset's write_mode
"""

from __future__ import annotations

from dataclasses import dataclass

from mdif.config.enums import ConnectorType, LoadMode, LoadType, WriteMode
from mdif.config.models import ConnectionConfig, DatasetConfig


@dataclass(frozen=True)
class LoadPlan:
    effective_load_type: LoadType
    write_mode: WriteMode
    reason: str
    watermark_from: str | None = None
    commit_watermark: bool = True


def plan_load(ds: DatasetConfig, conn: ConnectionConfig, load_mode: LoadMode, current_watermark: str | None,
              resolved_database: str | None = None, last_resolved_database: str | None = None) -> LoadPlan:
    files = conn.connector_type == ConnectorType.FILES

    if ds.load_type == LoadType.STREAM:
        return LoadPlan(LoadType.STREAM, WriteMode.APPEND, "stream")

    full_reason = None
    if load_mode == LoadMode.FULL:
        full_reason = "load_mode=full"
    elif ds.force_full_load:
        full_reason = "force_full_load"
    elif ds.load_type == LoadType.FULL:
        full_reason = "configured FULL"
    elif conn.is_dynamic_database and last_resolved_database and resolved_database != last_resolved_database:
        full_reason = f"resolved database changed {last_resolved_database} -> {resolved_database}"
    elif (not files and load_mode != LoadMode.RELOAD and current_watermark is None
          and ds.initial_watermark is None):
        full_reason = "first run (no committed watermark)"

    if full_reason:
        mode = WriteMode.REPLACE_PARTITION if conn.is_dynamic_database else WriteMode.OVERWRITE
        return LoadPlan(LoadType.FULL, mode, full_reason, None, commit_watermark=True)

    if load_mode == LoadMode.RELOAD:
        mode = WriteMode.MERGE if ds.primary_keys else (ds.write_mode or WriteMode.APPEND)
        return LoadPlan(LoadType.INCREMENTAL, mode, "reload window", None, commit_watermark=False)

    wm_from = current_watermark if current_watermark is not None else ds.initial_watermark
    return LoadPlan(LoadType.INCREMENTAL, ds.write_mode or WriteMode.APPEND,
                    "incremental from watermark" if not files else "incremental (Auto Loader state)",
                    None if files else wm_from, commit_watermark=not files)


def order_datasets(datasets: list[DatasetConfig], only: list[str] | None = None,
                   load_group: str | None = None) -> list[DatasetConfig]:
    """Active datasets in run order: priority (1 first), then load_sequence, then id."""
    picked = [d for d in datasets if d.is_active
              and (not only or d.dataset_id in only)
              and (load_group is None or d.load_group_code == load_group)]
    missing = sorted(set(only or []) - {d.dataset_id for d in picked})
    if missing:
        raise KeyError(f"datasets not found or inactive: {missing}")
    return sorted(picked, key=lambda d: (d.priority, d.load_sequence, d.dataset_id))
