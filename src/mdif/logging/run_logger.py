"""Run logging: the batch and per-dataset attempt lifecycle.

Replaces MOHESR usp_log_execution, usp_complete_execution, usp_complete_batch,
usp_insert_bronze_log and usp_get_current_watermark. Every write is an append to an
event table (V002); the latest event per id is the current state (V004 views).

Lifecycle:
    batch = logger.start_batch("daily", LoadMode.INCREMENTAL, triggered_by="schedule")
    with logger.execution(batch.batch_id, "sales_orders", attempt=1, stage="load") as ex:
        ...                        # an exception here logs Failed with a category, then re-raises
        ex.succeed(rows_read=10, rows_written=10, watermark_to="2026-10-05T10:00:00")
    logger.finalize_batch(batch.batch_id)   # sweeps orphaned Running rows, rolls up status
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from mdif.config.enums import (
    BatchStatus,
    ErrorCategory,
    ExecutionStatus,
    LoadMode,
)
from mdif.config.naming import Naming
from mdif.logging.error_classifier import classify
from mdif.metadata.executor import SqlExecutor
from mdif.utils.retry import with_retry
from mdif.utils.sql import quote_ident, sql_literal


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def new_id() -> str:
    return str(uuid.uuid4())


@dataclass
class BatchContext:
    batch_id: str
    started_at: datetime
    load_group_code: str
    load_mode: LoadMode


@dataclass
class BatchSummary:
    batch_id: str
    status: BatchStatus
    total: int
    succeeded: int
    failed: int
    skipped: int
    failed_dq: int
    swept_orphans: int


@dataclass
class ExecutionContext:
    """One dataset attempt. Created by RunLogger.execution(); call exactly one finish method."""

    logger: RunLogger
    execution_id: str
    batch_id: str
    dataset_id: str
    attempt: int
    stage: str
    started_at: datetime
    fields: dict[str, Any] = field(default_factory=dict)
    finished: bool = False

    def update(self, **values: Any) -> None:
        """Remember values (e.g. landing_path, resolved_database) for the final event."""
        self.fields.update(values)

    def succeed(self, **values: Any) -> None:
        self._finish(ExecutionStatus.SUCCEEDED, values)

    def skip(self, message: str = "no new data", **values: Any) -> None:
        values.setdefault("details", {})
        values["details"] = {**values["details"], "skip_reason": message}
        self._finish(ExecutionStatus.SKIPPED, values)

    def fail(self, error: BaseException | str, status: ExecutionStatus = ExecutionStatus.FAILED,
             **values: Any) -> ErrorCategory:
        info = classify(error)
        values.update(error_category=info.category, error_message=info.message, error_stack=info.stack)
        self._finish(status, values)
        return info.category

    def _finish(self, status: ExecutionStatus, values: Mapping[str, Any]) -> None:
        if self.finished:
            raise RuntimeError(f"execution {self.execution_id} already finished")
        self.fields.update(values)
        self.logger._write_execution_event(self, status, event_seq=1, ended_at=self.logger.clock())
        self.finished = True


class RunLogger:
    EXECUTION_COLUMNS = (
        "event_id", "event_seq", "event_ts", "execution_id", "batch_id", "project_code", "dataset_id",
        "attempt", "stage", "status", "effective_load_type", "write_mode", "rows_read", "rows_written",
        "rows_updated", "rows_deleted", "watermark_from", "watermark_to", "resolved_database",
        "landing_path", "target_table", "started_at", "ended_at", "duration_sec", "error_category",
        "error_message", "error_stack", "job_run_id", "task_run_id", "details",
    )
    BATCH_COLUMNS = (
        "event_id", "event_seq", "event_ts", "batch_id", "project_code", "load_group_code", "load_mode",
        "triggered_by", "job_id", "job_run_id", "status", "started_at", "ended_at", "duration_sec",
        "datasets_total", "datasets_succeeded", "datasets_failed", "datasets_skipped",
        "datasets_failed_dq", "parameters", "message",
    )

    def __init__(self, executor: SqlExecutor, naming: Naming, job_id: str | None = None,
                 job_run_id: str | None = None, task_run_id: str | None = None,
                 clock: Callable[[], datetime] = utcnow, log=print):
        self.x = executor
        self.n = naming
        self.project_code = naming.project.project_code
        self.job_id = job_id
        self.job_run_id = job_run_id
        self.task_run_id = task_run_id
        self.clock = clock
        self.log = log

    # ------------------------------------------------------------------ helpers
    def _t(self, name: str) -> str:
        return self.n.fq_table("logs", name)

    def _insert(self, table: str, columns: tuple[str, ...], row: Mapping[str, Any]) -> None:
        cols = ", ".join(quote_ident(c) for c in columns)
        vals = ", ".join(_literal(row.get(c)) for c in columns)
        sql = f"INSERT INTO {table} ({cols}) VALUES ({vals})"
        with_retry(lambda: self.x.execute(sql), f"insert {table}", log=self.log)

    # ------------------------------------------------------------------ batch
    def start_batch(self, load_group_code: str, load_mode: LoadMode | str, triggered_by: str = "manual",
                    parameters: Mapping[str, Any] | None = None, batch_id: str | None = None) -> BatchContext:
        ctx = BatchContext(batch_id or new_id(), self.clock(), load_group_code, LoadMode(load_mode))
        self._insert(self._t("batch_run"), self.BATCH_COLUMNS, {
            "event_id": new_id(), "event_seq": 0, "event_ts": ctx.started_at, "batch_id": ctx.batch_id,
            "project_code": self.project_code, "load_group_code": load_group_code,
            "load_mode": ctx.load_mode, "triggered_by": triggered_by, "job_id": self.job_id,
            "job_run_id": self.job_run_id, "status": BatchStatus.RUNNING, "started_at": ctx.started_at,
            "parameters": dict(parameters or {}),
        })
        self.log(f"[mdif] batch {ctx.batch_id} started: group={load_group_code} mode={ctx.load_mode}")
        return ctx

    def sweep_orphans(self, batch_id: str, message: str | None = None) -> int:
        """Mark every still-Running attempt of the batch as Failed (MOHESR usp_complete_batch backstop)."""
        now = self.clock()
        msg = message or "Marked Failed by batch finaliser: orphaned Running attempt (task died or was cancelled)."
        latest = self._t("vw_execution_latest")
        count_rows = self.x.query(
            f"SELECT count(*) AS n FROM {latest} WHERE batch_id = {sql_literal(batch_id)} AND status = 'Running'"
        )
        n = int(count_rows[0]["n"]) if count_rows else 0
        if n == 0:
            return 0
        select_cols = []
        overrides = {
            "event_id": "uuid()",
            "event_seq": "2",
            "event_ts": sql_literal(now),
            "status": sql_literal(ExecutionStatus.FAILED),
            "ended_at": sql_literal(now),
            "duration_sec": f"timestampdiff(SECOND, started_at, {sql_literal(now)})",
            "error_category": f"coalesce(error_category, {sql_literal(ErrorCategory.TRANSIENT)})",
            "error_message": f"coalesce(error_message, {sql_literal(msg)})",
        }
        for c in self.EXECUTION_COLUMNS:
            select_cols.append(f"{overrides[c]} AS {quote_ident(c)}" if c in overrides else quote_ident(c))
        cols = ", ".join(quote_ident(c) for c in self.EXECUTION_COLUMNS)
        sql = (f"INSERT INTO {self._t('execution_log')} ({cols}) SELECT {', '.join(select_cols)} "
               f"FROM {latest} WHERE batch_id = {sql_literal(batch_id)} AND status = 'Running'")
        with_retry(lambda: self.x.execute(sql), "sweep orphans", log=self.log)
        self.log(f"[mdif] batch {batch_id}: swept {n} orphaned Running attempt(s) to Failed")
        return n

    def batch_counts(self, batch_id: str) -> dict[str, int]:
        """Status counts over the latest run of each dataset in the batch (a later DQ stage wins over
        its load, and the last retry wins over earlier attempts)."""
        rows = self.x.query(f"""
SELECT status, count(*) AS n FROM (
  SELECT dataset_id, status FROM {self._t('vw_execution_latest')}
  WHERE batch_id = {sql_literal(batch_id)}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY dataset_id ORDER BY started_at DESC, event_ts DESC) = 1
) GROUP BY status""")
        return {r["status"]: int(r["n"]) for r in rows}

    @staticmethod
    def rollup_status(counts: Mapping[str, int]) -> tuple[BatchStatus, dict[str, int]]:
        """MOHESR usp_complete_batch status rules, with Failed_DQ counted as a failure."""
        succeeded = counts.get(ExecutionStatus.SUCCEEDED.value, 0)
        failed = counts.get(ExecutionStatus.FAILED.value, 0)
        skipped = counts.get(ExecutionStatus.SKIPPED.value, 0)
        failed_dq = counts.get(ExecutionStatus.FAILED_DQ.value, 0)
        total = sum(counts.values())
        accounted = succeeded + failed + skipped + failed_dq
        bad = failed + failed_dq
        if total == 0:
            status = BatchStatus.SUCCEEDED
        elif accounted < total:
            status = BatchStatus.PARTIAL_FAILURE
        elif bad > 0 and (succeeded + skipped) > 0:
            status = BatchStatus.PARTIAL_FAILURE
        elif bad > 0:
            status = BatchStatus.FAILED
        else:
            status = BatchStatus.SUCCEEDED
        return status, {"total": total, "succeeded": succeeded, "failed": failed, "skipped": skipped,
                        "failed_dq": failed_dq}

    def finalize_batch(self, batch_id: str, message: str | None = None) -> BatchSummary:
        swept = self.sweep_orphans(batch_id)
        status, c = self.rollup_status(self.batch_counts(batch_id))
        start_rows = self.x.query(
            f"SELECT started_at, load_group_code, load_mode, triggered_by, parameters "
            f"FROM {self._t('vw_batch_run_latest')} WHERE batch_id = {sql_literal(batch_id)}"
        )
        start = start_rows[0] if start_rows else {}
        now = self.clock()
        started_at = _as_datetime(start.get("started_at"))
        self._insert(self._t("batch_run"), self.BATCH_COLUMNS, {
            "event_id": new_id(), "event_seq": 1, "event_ts": now, "batch_id": batch_id,
            "project_code": self.project_code, "load_group_code": start.get("load_group_code"),
            "load_mode": start.get("load_mode"), "triggered_by": start.get("triggered_by"),
            "job_id": self.job_id, "job_run_id": self.job_run_id, "status": status,
            "started_at": started_at, "ended_at": now,
            "duration_sec": int((now - started_at).total_seconds()) if started_at else None,
            "datasets_total": c["total"], "datasets_succeeded": c["succeeded"],
            "datasets_failed": c["failed"], "datasets_skipped": c["skipped"],
            "datasets_failed_dq": c["failed_dq"], "parameters": start.get("parameters"),
            "message": message,
        })
        self.log(f"[mdif] batch {batch_id} finished: {status} {c} swept={swept}")
        return BatchSummary(batch_id, status, c["total"], c["succeeded"], c["failed"], c["skipped"],
                            c["failed_dq"], swept)

    # ------------------------------------------------------------------ executions
    def start_execution(self, batch_id: str, dataset_id: str, attempt: int = 1, stage: str = "load",
                        **fields: Any) -> ExecutionContext:
        ctx = ExecutionContext(self, new_id(), batch_id, dataset_id, attempt, stage, self.clock(), dict(fields))
        self._write_execution_event(ctx, ExecutionStatus.RUNNING, event_seq=0, ended_at=None)
        return ctx

    @contextmanager
    def execution(self, batch_id: str, dataset_id: str, attempt: int = 1, stage: str = "load",
                  **fields: Any) -> Iterator[ExecutionContext]:
        ctx = self.start_execution(batch_id, dataset_id, attempt, stage, **fields)
        try:
            yield ctx
        except BaseException as exc:
            if not ctx.finished:
                ctx.fail(exc)
            raise
        else:
            if not ctx.finished:
                ctx.fail("execution block ended without succeed(), skip() or fail()")

    def _write_execution_event(self, ctx: ExecutionContext, status: ExecutionStatus, event_seq: int,
                               ended_at: datetime | None) -> None:
        f = ctx.fields
        row = {
            **{k: f.get(k) for k in self.EXECUTION_COLUMNS},
            "event_id": new_id(), "event_seq": event_seq, "event_ts": ended_at or ctx.started_at,
            "execution_id": ctx.execution_id, "batch_id": ctx.batch_id, "project_code": self.project_code,
            "dataset_id": ctx.dataset_id, "attempt": ctx.attempt, "stage": ctx.stage, "status": status,
            "started_at": ctx.started_at, "ended_at": ended_at,
            "duration_sec": int((ended_at - ctx.started_at).total_seconds()) if ended_at else None,
            "job_run_id": self.job_run_id, "task_run_id": self.task_run_id,
        }
        self._insert(self._t("execution_log"), self.EXECUTION_COLUMNS, row)
        if status != ExecutionStatus.RUNNING:
            self.log(f"[mdif] {ctx.dataset_id} attempt {ctx.attempt} {ctx.stage}: {status}"
                     + (f" ({f.get('error_category')}) {str(f.get('error_message'))[:300]}"
                        if status in (ExecutionStatus.FAILED, ExecutionStatus.FAILED_DQ) else ""))

    # ------------------------------------------------------------------ watermarks
    def record_watermark(self, dataset_id: str, value: str | None, watermark_type: str | None,
                         execution_id: str, batch_id: str, resolved_database: str | None = None) -> None:
        """Commit a watermark. Call only after the Bronze write succeeded; never for reload mode."""
        if value is None:
            return
        self._insert(self._t("watermark_history"), (
            "event_id", "project_code", "dataset_id", "resolved_database", "watermark_value",
            "watermark_type", "execution_id", "batch_id", "recorded_at"), {
            "event_id": new_id(), "project_code": self.project_code, "dataset_id": dataset_id,
            "resolved_database": resolved_database, "watermark_value": str(value),
            "watermark_type": watermark_type, "execution_id": execution_id, "batch_id": batch_id,
            "recorded_at": self.clock(),
        })

    def current_watermark(self, dataset_id: str, resolved_database: str | None = None) -> str | None:
        rows = self.x.query(
            f"SELECT watermark_value FROM {self._t('vw_watermark_current')} "
            f"WHERE project_code = {sql_literal(self.project_code)} AND dataset_id = {sql_literal(dataset_id)} "
            f"AND coalesce(resolved_database, '') = {sql_literal(resolved_database or '')}"
        )
        return rows[0]["watermark_value"] if rows else None

    def last_success(self, dataset_id: str, stage: str = "load") -> dict[str, Any] | None:
        rows = self.x.query(
            f"SELECT execution_id, batch_id, resolved_database, watermark_to, ended_at "
            f"FROM {self._t('vw_execution_latest')} "
            f"WHERE project_code = {sql_literal(self.project_code)} AND dataset_id = {sql_literal(dataset_id)} "
            f"AND stage = {sql_literal(stage)} AND status = 'Succeeded' ORDER BY ended_at DESC LIMIT 1"
        )
        return rows[0] if rows else None

    def succeeded_executions(self, dataset_id: str, stage: str = "load") -> set[str]:
        """Every execution of a dataset stage that ended Succeeded (any batch)."""
        rows = self.x.query(
            f"SELECT DISTINCT execution_id FROM {self._t('execution_log')} "
            f"WHERE project_code = {sql_literal(self.project_code)} AND dataset_id = {sql_literal(dataset_id)} "
            f"AND stage = {sql_literal(stage)} AND status = 'Succeeded'"
        )
        return {r["execution_id"] for r in rows}

    # ------------------------------------------------------------------ other logs
    def record_schema_changes(self, dataset_id: str, execution_id: str, table_name: str,
                              changes: list[Mapping[str, Any]], action_taken: str) -> None:
        cols = ("event_id", "project_code", "dataset_id", "execution_id", "table_name", "change_type",
                "column_name", "old_type", "new_type", "action_taken", "detected_at")
        now = self.clock()
        for ch in changes:
            self._insert(self._t("schema_change_log"), cols, {
                "event_id": new_id(), "project_code": self.project_code, "dataset_id": dataset_id,
                "execution_id": execution_id, "table_name": table_name, "action_taken": action_taken,
                "detected_at": now, **{k: ch.get(k) for k in ("change_type", "column_name", "old_type", "new_type")},
            })

    def record_connection_test(self, connection_id: str, operation: str, status: str, latency_ms: int | None,
                               message: str | None, details: Mapping[str, Any] | None = None) -> None:
        cols = ("event_id", "project_code", "connection_id", "operation", "status", "latency_ms", "message",
                "details", "tested_by", "tested_at", "job_run_id")
        self._insert(self._t("connection_test_log"), cols, {
            "event_id": new_id(), "project_code": self.project_code, "connection_id": connection_id,
            "operation": operation, "status": status, "latency_ms": latency_ms, "message": message,
            "details": dict(details or {}), "tested_by": self.x.current_user(), "tested_at": self.clock(),
            "job_run_id": self.job_run_id,
        })


def _literal(value: Any) -> str:
    if isinstance(value, Mapping):
        return sql_literal(json.dumps(value, sort_keys=True, default=str))
    return sql_literal(value)


def _as_datetime(value: Any) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return value
    text = str(value).replace("T", " ").replace("Z", "")
    return datetime.fromisoformat(text)
