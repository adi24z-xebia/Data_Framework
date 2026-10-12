"""The three Lakeflow Jobs tasks of a batch job, as plain functions (notebooks 20/21/22 call them).

    batch_start      -> start a batch, choose datasets, publish {batch_id, datasets} as task values
    process_dataset  -> for_each iteration: ingest one dataset into Bronze, then DQ into Silver
    batch_finalize   -> run_if ALL_DONE: sweep orphans, roll up status, list alerts

Replaces MOHESR's ADF master pipeline (Lookup -> ForEach -> child pipeline -> usp_complete_batch).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from mdif import __version__
from mdif.config.enums import RETRYABLE_CATEGORIES, LoadMode, LoadType
from mdif.config.models import ADHOC_GROUP, DatasetConfig, ProjectConfig
from mdif.config.naming import Naming
from mdif.connectors.base import SecretGetter
from mdif.engine.ingest import IngestContext
from mdif.engine.pipeline import DatasetPipeline, PipelineOutcome
from mdif.engine.planner import order_datasets
from mdif.logging.run_logger import BatchSummary, RunLogger
from mdif.metadata.executor import SparkExecutor, SqlExecutor
from mdif.metadata.repository import MetadataRepository
from mdif.utils.sql import sql_literal

NO_DATASETS = "__none__"   # for_each needs a non-empty input list


@dataclass
class Services:
    executor: SqlExecutor
    naming: Naming
    repo: MetadataRepository
    logger: RunLogger


def services(spark: Any, project: ProjectConfig, job_id: str | None = None, job_run_id: str | None = None,
             task_run_id: str | None = None, log=print, executor: SqlExecutor | None = None) -> Services:
    x = executor or SparkExecutor(spark)
    n = Naming(project)
    return Services(x, n, MetadataRepository(x, n, __version__),
                    RunLogger(x, n, job_id=job_id, job_run_id=job_run_id, task_run_id=task_run_id, log=log))


def retry_candidates(s: Services) -> set[str]:
    """Datasets whose latest load attempt failed with a retryable category."""
    cats = ", ".join(sql_literal(c.value) for c in RETRYABLE_CATEGORIES)
    rows = s.executor.query(
        f"SELECT dataset_id FROM {s.naming.fq_table('logs', 'vw_dataset_latest_attempt')} "
        f"WHERE project_code = {sql_literal(s.naming.project.project_code)} AND status = 'Failed' "
        f"AND error_category IN ({cats})"
    )
    return {r["dataset_id"] for r in rows}


def select_datasets(s: Services, load_group: str | None, only: list[str] | None,
                    load_mode: LoadMode) -> tuple[list[DatasetConfig], list[str]]:
    """Ordered batch datasets, plus STREAM datasets that were left out."""
    code = s.naming.project.project_code
    inactive = {c.connection_id for c in s.repo.list("connection", {"project_code": code}) if not c.is_active}
    all_ds = [d for d in s.repo.list("dataset", {"project_code": code})
              if d.connection_id not in inactive]   # datasets on an inactive connection are skipped
    ordered = order_datasets(all_ds, only, None if only else load_group)  # type: ignore[arg-type]
    if load_mode == LoadMode.RETRY:
        retry = retry_candidates(s)
        ordered = [d for d in ordered if d.dataset_id in retry]
    streams = [d.dataset_id for d in ordered if d.load_type == LoadType.STREAM]
    return [d for d in ordered if d.load_type != LoadType.STREAM], streams


@dataclass
class BatchStart:
    batch_id: str
    datasets: list[str]
    skipped_streams: list[str] = field(default_factory=list)

    @property
    def task_value_datasets(self) -> list[str]:
        return self.datasets or [NO_DATASETS]


def batch_start(s: Services, load_group: str | None, only: list[str] | None, load_mode: LoadMode | str,
                triggered_by: str, reload_from: str | None = None, reload_to: str | None = None) -> BatchStart:
    mode = LoadMode(load_mode)
    if mode == LoadMode.RELOAD and not (reload_from or reload_to):
        raise ValueError("load_mode=reload needs reload_from and/or reload_to")
    datasets, streams = select_datasets(s, load_group, only, mode)
    batch = s.logger.start_batch(load_group or ADHOC_GROUP, mode, triggered_by, {
        "only_datasets": only, "load_group": load_group, "reload_from": reload_from, "reload_to": reload_to,
        "datasets": [d.dataset_id for d in datasets], "skipped_streams": streams,
    })
    return BatchStart(batch.batch_id, [d.dataset_id for d in datasets], streams)


def process_dataset(spark: Any, s: Services, batch_id: str, dataset_id: str, load_mode: LoadMode | str,
                    reload_from: str | None = None, reload_to: str | None = None,
                    secrets: SecretGetter | None = None, run_dq: bool = True, log=print) -> PipelineOutcome | None:
    if dataset_id == NO_DATASETS:
        log("[mdif] nothing to process in this batch")
        return None
    ds = s.repo.get_dataset(dataset_id)
    ctx = IngestContext(spark=spark, naming=s.naming, repo=s.repo, logger=s.logger, batch_id=batch_id,
                        secrets=secrets, load_mode=LoadMode(load_mode), reload_from=reload_from,
                        reload_to=reload_to, log=log)
    return DatasetPipeline(ctx, run_dq=run_dq).run(ds)


@dataclass
class BatchEnd:
    summary: BatchSummary
    alerts: list[dict[str, Any]]


def batch_finalize(s: Services, batch_id: str) -> BatchEnd:
    summary = s.logger.finalize_batch(batch_id)
    alerts = s.executor.query(
        f"SELECT dataset_id, target_table, status, error_category, left(error_message, 500) AS error_message "
        f"FROM {s.naming.fq_table('logs', 'vw_alerts')} WHERE batch_id = {sql_literal(batch_id)}"
    )
    return BatchEnd(summary, alerts)
