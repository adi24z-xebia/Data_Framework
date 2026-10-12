"""On-demand loads ("Load now"): run chosen datasets right away, outside their load group's schedule.

They run in the project's ad-hoc job (deploy.jobs.adhoc_job_spec): the same batch_start -> process_dataset ->
batch_finalize notebooks as a scheduled group, so each run is a logged batch (load group 'adhoc') with
execution, watermark and DQ logs. The job is created on first use when a deploy has not made it yet.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any

from mdif.config.models import DatasetConfig, ProjectConfig
from mdif.deploy.jobs import (
    active_runs,
    adhoc_job_name,
    deploy_adhoc_job,
    find_job_id,
    job_name,
    run_job_now,
)
from mdif_app.deployer import missing_release

LOAD_MODES = {
    "incremental": "Incremental: only new or changed rows",
    "full": "Full: reload everything",
    "reload": "Reload a window (watermark unchanged)",
}


@dataclass
class LoadNowResult:
    job_id: int
    run_id: int
    url: str
    created_job: bool = False
    datasets: list[str] = field(default_factory=list)


def busy_groups(w: Any, project: ProjectConfig, datasets: list[DatasetConfig]) -> dict[str, list[str]]:
    """Load groups of these datasets whose own job has a run in progress: {group: [dataset ids]}."""
    by_group: dict[str, list[str]] = {}
    for d in datasets:
        by_group.setdefault(d.load_group_code, []).append(d.dataset_id)
    busy = {}
    for group, ids in by_group.items():
        job_id = find_job_id(w, job_name(project, group))
        if job_id is not None and active_runs(w, job_id):
            busy[group] = ids
    return busy


def load_parameters(dataset_ids: list[str], mode: str, reload_from: date | str | None = None,
                    reload_to: date | str | None = None) -> dict[str, str]:
    if not dataset_ids:
        raise ValueError("pick at least one dataset")
    if mode not in LOAD_MODES:
        raise ValueError(f"unknown load mode '{mode}'")
    r_from, r_to = (str(v) if v else "" for v in (reload_from, reload_to))
    if mode == "reload":
        if not (r_from or r_to):
            raise ValueError("a reload needs a 'from' and/or 'to' date")
        if r_from and r_to and r_to <= r_from:
            raise ValueError("'to' must be after 'from' (it is exclusive)")
    else:
        r_from = r_to = ""
    return {"load_mode": mode, "only_datasets": ",".join(dataset_ids), "reload_from": r_from, "reload_to": r_to}


class ReleaseMissing(RuntimeError):
    """The app's wheel is not in the workspace: the project needs a redeploy before jobs use it."""


def load_now(w: Any, project: ProjectConfig, dataset_ids: list[str], mode: str, reload_from: date | str | None = None,
             reload_to: date | str | None = None, paths: Any = None) -> LoadNowResult:
    """Start the ad-hoc job for these datasets. paths: deployer.DeployPaths of this app's release; when given,
    the run is refused if that wheel is not uploaded (the ad-hoc job is made by this app's version)."""
    params = load_parameters(dataset_ids, mode, reload_from, reload_to)
    if paths is not None and (problem := missing_release(w, paths)):
        raise ReleaseMissing(problem)
    job_id = find_job_id(w, adhoc_job_name(project))
    created = False
    if job_id is None:
        if paths is None:
            raise RuntimeError(f"job {adhoc_job_name(project)} not found: run Deploy first")
        job_id = int(deploy_adhoc_job(w, project, paths.folder, paths.wheel, paths.project_yaml)["job_id"])
        created = True
    run_id = run_job_now(w, job_id, params)
    return LoadNowResult(job_id, run_id, f"{w.config.host.rstrip('/')}/jobs/{job_id}/runs/{run_id}", created,
                         list(dataset_ids))
