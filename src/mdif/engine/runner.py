"""Runs a whole batch in the calling notebook: start -> (ingest + DQ) each dataset in order -> finalize.

Same functions as the Lakeflow Jobs batch job (engine.orchestration), run sequentially instead of in a
for_each task. Use it for ad-hoc loads and demos; schedules use the job.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from mdif.config.enums import LoadMode
from mdif.config.models import ProjectConfig
from mdif.connectors.base import SecretGetter
from mdif.engine.orchestration import batch_finalize, batch_start, process_dataset, services
from mdif.engine.pipeline import PipelineOutcome
from mdif.logging.run_logger import BatchSummary


@dataclass
class LoadRunResult:
    summary: BatchSummary
    outcomes: list[PipelineOutcome]
    skipped_streams: list[str]
    alerts: list[dict[str, Any]]


def run_load(spark: Any, project: ProjectConfig, load_group: str | None = None, only: list[str] | None = None,
             load_mode: LoadMode | str = LoadMode.INCREMENTAL, reload_from: str | None = None,
             reload_to: str | None = None, triggered_by: str = "notebook", secrets: SecretGetter | None = None,
             job_id: str | None = None, job_run_id: str | None = None, run_dq: bool = True,
             log=print) -> LoadRunResult:
    s = services(spark, project, job_id=job_id, job_run_id=job_run_id, log=log)
    start = batch_start(s, load_group, only, load_mode, triggered_by, reload_from, reload_to)
    if start.skipped_streams:
        log(f"[mdif] STREAM datasets run in the stream job, not a batch: {start.skipped_streams}")
    outcomes: list[PipelineOutcome] = []
    try:
        for dataset_id in start.datasets:
            out = process_dataset(spark, s, start.batch_id, dataset_id, load_mode, reload_from, reload_to,
                                  secrets=secrets, run_dq=run_dq, log=log)
            if out is not None:
                outcomes.append(out)
    finally:
        end = batch_finalize(s, start.batch_id)
    return LoadRunResult(end.summary, outcomes, start.skipped_streams, end.alerts)
