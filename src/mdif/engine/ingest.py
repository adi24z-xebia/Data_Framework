"""ingest one dataset: plan -> read -> land (landing table) -> drift -> audit -> Bronze -> watermark -> log.

Each attempt is its own ctl.execution_log run (Running -> Succeeded | Skipped | Failed). Retries
happen here, in-process, only for retryable categories (Jobs task retries cannot filter by error).
A dataset failure never raises out of Ingestor.run: the batch keeps going and the outcome says why.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from mdif.config.enums import (
    ConnectorType,
    ExecutionStatus,
    LandingFormat,
    LoadMode,
    LoadType,
    WatermarkType,
    WriteMode,
)
from mdif.config.models import ConnectionConfig, DatasetConfig
from mdif.config.naming import Naming
from mdif.connectors.base import WATERMARK_COL, ReadRequest, SecretGetter, get_connector
from mdif.connectors.jdbc.dialects import format_watermark, parse_watermark
from mdif.engine.audit import add_audit_columns
from mdif.engine.drift import apply_drift_policy
from mdif.engine.landing import (
    LandedSlice,
    land_to_table,
    land_to_volume,
    landing_execution_ids,
    stream_to_landing,
)
from mdif.engine.planner import LoadPlan, plan_load
from mdif.engine.writer import target_schema, write_batch
from mdif.logging.error_classifier import MdifConfigError, classify
from mdif.logging.run_logger import RunLogger
from mdif.metadata.repository import MetadataRepository


@dataclass
class IngestContext:
    spark: Any
    naming: Naming
    repo: MetadataRepository
    logger: RunLogger
    batch_id: str
    secrets: SecretGetter | None = None
    load_mode: LoadMode = LoadMode.INCREMENTAL
    reload_from: str | None = None
    reload_to: str | None = None
    run_date: str = field(default_factory=lambda: datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    sleep: Callable[[float], None] = time.sleep
    log: Callable[[str], None] = print


@dataclass
class DatasetOutcome:
    dataset_id: str
    status: ExecutionStatus
    attempts: int
    execution_id: str | None = None
    rows_read: int | None = None
    rows_written: int | None = None
    rows_updated: int | None = None
    watermark_to: str | None = None
    error_category: str | None = None
    message: str | None = None
    write_mode: WriteMode | None = None
    effective_load_type: LoadType | None = None


def later_watermark(current: str | None, new: str | None, wm_type: WatermarkType | None) -> str | None:
    """Never move a watermark backwards (lookback re-reads rows below the current value)."""
    if new is None:
        return current
    if current is None:
        return new
    t = wm_type or WatermarkType.TIMESTAMP
    return new if parse_watermark(new, t) > parse_watermark(current, t) else current


class Ingestor:
    def __init__(self, ctx: IngestContext):
        self.ctx = ctx
        self._connections: dict[str, ConnectionConfig] = {}

    def connection(self, connection_id: str) -> ConnectionConfig:
        if connection_id not in self._connections:
            self._connections[connection_id] = self.ctx.repo.get_connection(connection_id)
        return self._connections[connection_id]

    # ----------------------------------------------------------------------------- public
    def run(self, ds: DatasetConfig) -> DatasetOutcome:
        total = ds.max_retries + 1
        last: DatasetOutcome | None = None
        for attempt in range(1, total + 1):
            holder: dict[str, Any] = {}
            try:
                return self._attempt(ds, attempt, holder)
            except Exception as exc:  # noqa: BLE001 - classified, logged, returned
                info = classify(exc)
                last = DatasetOutcome(ds.dataset_id, ExecutionStatus.FAILED, attempt, holder.get("execution_id"),
                                      error_category=str(info.category), message=info.message[:2000])
                if info.retryable and attempt < total:
                    self.ctx.log(f"[mdif] {ds.dataset_id}: attempt {attempt}/{total} failed ({info.category}); "
                                 f"retrying in {ds.retry_interval_sec}s")
                    self.ctx.sleep(ds.retry_interval_sec)
                    continue
                return last
        return last  # type: ignore[return-value]

    # ----------------------------------------------------------------------------- one attempt
    def _attempt(self, ds: DatasetConfig, attempt: int, holder: dict[str, Any]) -> DatasetOutcome:
        c, n = self.ctx, self.ctx.naming
        conn = self.connection(ds.connection_id)
        bronze = n.bronze_table(ds)
        with c.logger.execution(c.batch_id, ds.dataset_id, attempt, stage="load", target_table=bronze) as ex:
            holder["execution_id"] = ex.execution_id
            if ds.load_type == LoadType.STREAM:
                raise MdifConfigError("MdifConfigError: STREAM datasets run in the stream job (Phase 5), not a batch")
            connector = get_connector(conn, c.spark, c.secrets, n.project)

            resolved_db = connector.resolve_database() if conn.is_dynamic_database else None
            last = c.logger.last_success(ds.dataset_id) if conn.is_dynamic_database else None
            current_wm = c.logger.current_watermark(ds.dataset_id, resolved_db)
            plan = plan_load(ds, conn, c.load_mode, current_wm, resolved_db,
                             (last or {}).get("resolved_database"))
            ex.update(effective_load_type=plan.effective_load_type, write_mode=plan.write_mode,
                      resolved_database=resolved_db, watermark_from=plan.watermark_from,
                      details={"plan_reason": plan.reason})
            c.log(f"[mdif] {ds.dataset_id}: {plan.effective_load_type}/{plan.write_mode} ({plan.reason})")

            request = ReadRequest(
                dataset=ds, effective_load_type=plan.effective_load_type, watermark_from=plan.watermark_from,
                resolved_database=resolved_db,
                reload_from=c.reload_from if c.load_mode == LoadMode.RELOAD else None,
                reload_to=c.reload_to if c.load_mode == LoadMode.RELOAD else None,
                landing_incoming_path=n.landing_incoming_path(ds),
                checkpoint_path=n.checkpoint_path(ds, "autoloader"),
            )
            result = connector.read_batch(request)
            details = {"plan_reason": plan.reason, "source_query": result.source_query, **result.notes}

            if result.df is None:
                ex.skip(result.notes.get("skip_reason", "nothing to read"), details=details)
                return DatasetOutcome(ds.dataset_id, ExecutionStatus.SKIPPED, attempt, ex.execution_id,
                                      message=result.notes.get("skip_reason"))

            return self._batch(ds, conn, plan, result, bronze, ex, attempt, details, current_wm, resolved_db)

    def _batch(self, ds: DatasetConfig, conn: ConnectionConfig, plan: LoadPlan, result: Any, bronze: str, ex: Any,
               attempt: int, details: dict[str, Any], current_wm: str | None,
               resolved_db: str | None) -> DatasetOutcome:
        from pyspark.sql import functions as F

        c = self.ctx
        landed = self._land(ds, plan, result, ex, resolved_db)
        df, rows, landing_path = landed.df, landed.rows, landed.location
        details["renamed_columns"] = landed.renamed_columns
        if landed.carried_over:
            details["carried_over_executions"] = landed.carried_over
            c.log(f"[mdif] {ds.dataset_id}: also loading {len(landed.carried_over)} landed slice(s) "
                  f"that never reached Bronze: {landed.carried_over}")
        ex.update(landing_path=landing_path, rows_read=rows)

        if rows == 0:
            reason = "no new files" if conn.connector_type == ConnectorType.FILES else "source returned no rows"
            ex.skip(reason, details=details)
            return DatasetOutcome(ds.dataset_id, ExecutionStatus.SKIPPED, attempt, ex.execution_id, rows_read=0,
                                  message=reason)

        new_wm = None
        if result.has_watermark_column and WATERMARK_COL in df.columns:
            new_wm = format_watermark(df.agg(F.max(WATERMARK_COL)).collect()[0][0])

        drift = apply_drift_policy(df, target_schema(c.spark, bronze), ds.schema_drift_action, plan.write_mode,
                                   plan.effective_load_type, ds.expected_column_count)
        if drift.has_changes:
            c.logger.record_schema_changes(ds.dataset_id, ex.execution_id, bronze, drift.changes, drift.action_taken)
            details["schema_drift"] = {"action": drift.action_taken, "changes": len(drift.changes)}

        audited = add_audit_columns(drift.df, batch_id=c.batch_id, execution_id=ex.execution_id,
                                    load_type=str(plan.effective_load_type),
                                    source_system_code=ds.source_system_code,
                                    source_object=_object_name(ds), source_database=resolved_db)
        replace_values, replace_key = None, None
        if plan.write_mode == WriteMode.REPLACE_PARTITION and conn.is_dynamic_database:
            replace_values, replace_key = [resolved_db], "_source_database"
        metrics = write_batch(c.spark, audited, bronze, ds, plan.write_mode, drift.write_options,
                              replace_values, replace_key)

        wm_to = None
        if plan.commit_watermark and new_wm is not None:
            wm_to = later_watermark(current_wm, new_wm, ds.watermark_type)
            c.logger.record_watermark(ds.dataset_id, wm_to, str(ds.watermark_type or WatermarkType.TIMESTAMP),
                                      ex.execution_id, c.batch_id, resolved_db)
        details["delta"] = {"operation": metrics.operation, "version": metrics.table_version,
                            "created_table": metrics.created_table, **metrics.raw}
        ex.succeed(rows_written=metrics.rows_written, rows_updated=metrics.rows_updated,
                   rows_deleted=metrics.rows_deleted, watermark_to=wm_to, details=details)
        return DatasetOutcome(ds.dataset_id, ExecutionStatus.SUCCEEDED, attempt, ex.execution_id, rows,
                              metrics.rows_written, metrics.rows_updated, wm_to, write_mode=plan.write_mode,
                              effective_load_type=plan.effective_load_type)

    def _land(self, ds: DatasetConfig, plan: LoadPlan, result: Any, ex: Any, resolved_db: str | None) -> LandedSlice:
        """Write the extract to the landing zone and return the slice Bronze reads."""
        c, n = self.ctx, self.ctx.naming
        if result.df.isStreaming:      # file drops through Auto Loader: everything new goes to the landing table
            table = n.landing_table(ds)

            def unloaded() -> list[str]:
                landed = landing_execution_ids(c.spark, table) - {ex.execution_id}
                return sorted(landed - c.logger.succeeded_executions(ds.dataset_id)) if landed else []

            return stream_to_landing(c.spark, result.df, table, n.checkpoint_path(ds, "landing"),
                                     ex.execution_id, c.batch_id, carry_over=unloaded)
        if ds.landing_format == LandingFormat.DELTA:
            return land_to_table(c.spark, result.df, n.landing_table(ds), ex.execution_id, c.batch_id)
        return land_to_volume(c.spark, result.df, n.landing_slice_path(ds, c.run_date, ex.execution_id),
                              ds.landing_format, {
                                  "project_code": n.project.project_code, "dataset_id": ds.dataset_id,
                                  "batch_id": c.batch_id, "execution_id": ex.execution_id,
                                  "effective_load_type": str(plan.effective_load_type),
                                  "watermark_from": plan.watermark_from, "resolved_database": resolved_db,
                                  "source_query": result.source_query})


def _object_name(ds: DatasetConfig) -> str:
    return f"{ds.source_schema}.{ds.source_object}" if ds.source_schema else ds.source_object
