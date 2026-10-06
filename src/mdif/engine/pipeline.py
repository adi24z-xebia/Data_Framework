"""One dataset end to end: ingest into Bronze, then DQ into Silver / quarantine.

This is the unit a Lakeflow Jobs for_each iteration runs (notebook 21_process_dataset) and what
run_load calls in a loop. DQ runs only after a successful load that wrote rows.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from mdif.config.enums import ExecutionStatus
from mdif.config.models import DatasetConfig
from mdif.dq.runner import DQOutcome, DQRunner
from mdif.engine.ingest import DatasetOutcome, IngestContext, Ingestor


@dataclass
class PipelineOutcome:
    ingest: DatasetOutcome
    dq: DQOutcome | None = None

    @property
    def dataset_id(self) -> str:
        return self.ingest.dataset_id

    @property
    def status(self) -> str:
        if self.ingest.status != ExecutionStatus.SUCCEEDED or self.dq is None:
            return str(self.ingest.status)
        return {"ENGINE_ERROR": "Failed"}.get(self.dq.status, "Succeeded" if self.dq.status == "Skipped"
                                              else self.dq.status)

    @property
    def failed(self) -> bool:
        return self.status in ("Failed", "Failed_DQ")

    def summary(self) -> dict[str, Any]:
        i, d = self.ingest, self.dq
        return {
            "dataset_id": i.dataset_id, "status": self.status, "load_status": str(i.status),
            "attempts": i.attempts, "load_type": str(i.effective_load_type) if i.effective_load_type else None,
            "write_mode": str(i.write_mode) if i.write_mode else None, "rows_read": i.rows_read,
            "rows_written": i.rows_written, "watermark_to": i.watermark_to, "error_category": i.error_category,
            "dq_status": d.status if d else None, "dq_mode": d.mode if d else None,
            "dq_errors": d.error_rows if d else None, "dq_warnings": d.warning_rows if d else None,
            "dq_checks": d.checks_applied if d else None, "dq_skipped": len(d.skipped) if d else None,
            "message": (d.message if d and d.message else i.message),
        }


class DatasetPipeline:
    def __init__(self, ctx: IngestContext, dq_engine_factory: Callable[[Any], Any] | None = None,
                 custom_functions: dict[str, Callable] | None = None, run_dq: bool = True):
        self.ctx = ctx
        self.ingestor = Ingestor(ctx)
        kwargs: dict[str, Any] = {"custom_functions": custom_functions, "log": ctx.log}
        if dq_engine_factory is not None:
            kwargs["engine_factory"] = dq_engine_factory
        self.dq = DQRunner(ctx.spark, ctx.naming, ctx.repo, ctx.logger, **kwargs) if run_dq else None

    def run(self, ds: DatasetConfig) -> PipelineOutcome:
        ingest = self.ingestor.run(ds)
        if self.dq is None or ingest.status != ExecutionStatus.SUCCEEDED or not ingest.execution_id:
            return PipelineOutcome(ingest)
        try:
            dq = self.dq.run(ds, self.ctx.batch_id, ingest.execution_id, ingest.write_mode)  # type: ignore[arg-type]
        except Exception as exc:  # noqa: BLE001 - logged by the dq execution context; keep the batch going
            from mdif.dq.runner import DQOutcome
            from mdif.logging.error_classifier import classify

            dq = DQOutcome(ds.dataset_id, "", "ENGINE_ERROR", str(ds.effective_dq_mode(self.ctx.naming.project)),
                           message=classify(exc).message[:2000])
        return PipelineOutcome(ingest, dq)
