"""Deploys the framework into a workspace from the app. Idempotent: every step can run again.

Steps (each reported as it runs so the UI can show progress):
  folder     create the workspace folder
  notebooks  import every notebook of the release into the folder (overwrite)
  bootstrap  catalog check, schemas, Volumes, migrations, project row, rule library (via the SQL warehouse)
  upload     wheel + project YAML into the project's framework Volume
  config     import connections / datasets / load groups / DQ rules from the YAML (optional)
  demo       seed the demo ERP source tables and drop the first demo file (demo connections / datasets only)
  secrets    create the project's secret scope if missing
  jobs       one batch job per load group + the on-demand (Load now) job + the connection-ops job
"""

from __future__ import annotations

import base64
import io
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

import yaml

import mdif
from mdif.bootstrap import bootstrap
from mdif.config.models import ProjectBundle, ProjectConfig
from mdif.config.naming import Naming
from mdif.demo import (
    DEFAULT_DEMO_FOLDER,
    demo_folder,
    demo_schema,
    is_demo_connection,
    is_demo_file_dataset,
    next_demo_file,
    seed_demo_source,
)
from mdif.deploy.jobs import deploy_adhoc_job, deploy_batch_jobs, ops_job_spec, run_job_now, upsert_job
from mdif.metadata.executor import SqlExecutor
from mdif.metadata.repository import MetadataRepository, dump_bundle_yaml
from mdif_app.release import Release


@dataclass
class StepResult:
    key: str
    title: str
    ok: bool
    detail: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class DeployPaths:
    folder: str
    wheel: str
    project_yaml: str


def deploy_paths(project: ProjectConfig, release: Release) -> DeployPaths:
    n = Naming(project)
    wheel_name = release.wheel.name if release.wheel else f"mdif-{mdif.__version__}-py3-none-any.whl"
    return DeployPaths(project.workspace_folder.rstrip("/"), f"{n.framework_volume}/{wheel_name}",
                       f"{n.framework_volume}/{project.project_code}.project.yaml")


def missing_release(w: Any, paths: DeployPaths) -> str | None:
    """Why jobs must not be created or reset from this app yet: its wheel is not in the workspace (the app was
    upgraded but the project not redeployed). None when the wheel is there."""
    from databricks.sdk.errors import NotFound

    try:
        w.files.get_metadata(paths.wheel)
        return None
    except NotFound:
        return (f"This app is mdif {mdif.__version__}, but {paths.wheel} is not in the workspace, so a job "
                "using it would fail to install. Open Deploy and deploy the project again; untick 'Import "
                "connections, datasets and rules' to keep your edits.")


def ensure_scope(w: Any, scope: str) -> bool:
    """Create a secret scope if missing. Returns True when it was created."""
    existing = {s.name for s in w.secrets.list_scopes()}
    if scope in existing:
        return False
    w.secrets.create_scope(scope=scope)
    return True


def deploy(w: Any, executor: SqlExecutor, release: Release, bundle: ProjectBundle, import_config: bool = True,
           deploy_jobs: bool = True, schedule_paused: bool = True, notify_emails: list[str] | None = None,
           run_demo: bool = False, log: Callable[[str], None] = lambda _m: None) -> Iterator[StepResult]:
    from databricks.sdk.service.workspace import ImportFormat, Language

    project = bundle.project
    paths = deploy_paths(project, release)
    if release.problems:
        yield StepResult("release", "Check release", False, "; ".join(release.problems))
        return

    # folder + notebooks
    w.workspace.mkdirs(paths.folder)
    yield StepResult("folder", "Create workspace folder", True, paths.folder)
    names = []
    for nb in release.notebooks:
        w.workspace.import_(path=f"{paths.folder}/{nb.stem}",
                            content=base64.b64encode(nb.read_bytes()).decode("ascii"),
                            format=ImportFormat.SOURCE, language=Language.PYTHON, overwrite=True)
        names.append(nb.stem)
    yield StepResult("notebooks", "Import notebooks", True, f"{len(names)} notebooks", {"notebooks": names})

    # bootstrap through the warehouse
    lines: list[str] = []
    report = bootstrap(executor, project, log=lambda m: (lines.append(m), log(m)))
    applied = report.migrations.applied if report.migrations else []
    yield StepResult("bootstrap", "Create schemas, volumes and tables", True,
                     f"catalog {report.catalog}; migrations applied {applied or 'none (up to date)'}",
                     {"report": report.as_dict(), "log": lines})

    # wheel + YAML into the framework Volume
    w.files.upload(paths.wheel, io.BytesIO(release.wheel.read_bytes()), overwrite=True)  # type: ignore[union-attr]
    text = dump_bundle_yaml(bundle)
    w.files.upload(paths.project_yaml, io.BytesIO(text.encode("utf-8")), overwrite=True)
    yield StepResult("upload", "Upload wheel and project YAML", True, f"{paths.wheel}\n{paths.project_yaml}")

    repo = MetadataRepository(executor, Naming(project), mdif.__version__)
    if import_config:
        results = repo.import_bundle(bundle, source="ui")
        changed = {k: vars(v) for k, v in results.items() if v.inserted or v.updated}
        yield StepResult("config", "Import project configuration", True,
                         ", ".join(f"{k}: +{v['inserted']} ~{v['updated']}" for k, v in changed.items()) or "no changes",
                         {"results": {k: vars(v) for k, v in results.items()}})

    demo_conns = [c for c in bundle.connections if is_demo_connection(c) and c.is_active]
    demo_ds = [d for d in bundle.datasets if is_demo_file_dataset(d)]
    if import_config and (demo_conns or demo_ds):
        notes = []
        for c in demo_conns:
            counts = seed_demo_source(executor, str(c.database), demo_schema(c))
            notes.append(f"{c.database}.{demo_schema(c)}: " + ", ".join(f"{k} {v}" for k, v in counts.items()))
        n = Naming(project)
        for ds in demo_ds:
            dropped = drop_next_demo_file(w, n.landing_incoming_path(ds), only_if_empty=True,
                                          folder=demo_folder(ds) or DEFAULT_DEMO_FOLDER)
            notes.append(f"{ds.dataset_id}: {'dropped ' + dropped if dropped else 'files already present'}")
        if demo_ds:
            groups = sorted({d.load_group_code for d in demo_ds if d.load_group_code})
            notes.append("files are in landing only; Bronze, DQ and Silver are built when a job runs: "
                         f"Runs > Run now > {' / '.join(groups)}")
        yield StepResult("demo", "Prepare demo data", True, "; ".join(notes))

    created = ensure_scope(w, project.resolved_secret_scope)
    yield StepResult("secrets", "Secret scope", True,
                     f"{project.resolved_secret_scope} {'created' if created else 'already exists'}")

    if deploy_jobs:
        groups = repo.list("load_group", {"project_code": project.project_code})
        jobs = deploy_batch_jobs(w, project, groups, paths.folder, paths.wheel, paths.project_yaml,  # type: ignore[arg-type]
                                 notify_emails, schedule_paused)
        jobs.append({**upsert_job(w, ops_job_spec(project, paths.folder, paths.wheel, paths.project_yaml)),
                     "load_group": "(connection ops)", "schedule": None})
        jobs.append(deploy_adhoc_job(w, project, paths.folder, paths.wheel, paths.project_yaml, notify_emails))
        yield StepResult("jobs", "Create or update jobs", True,
                         ", ".join(f"{j['name']} ({j['action']})" for j in jobs), {"jobs": jobs})

        if run_demo and import_config and demo_ds:
            yield start_demo_runs(w, project, demo_ds, jobs)


def start_demo_runs(w: Any, project: ProjectConfig, demo_ds: list[Any], jobs: list[dict[str, Any]]) -> StepResult:
    """Start the batch job of every load group with demo file datasets, so Bronze, DQ and Silver get built."""
    by_group = {j.get("load_group"): j for j in jobs}
    started = []
    for group in sorted({d.load_group_code for d in demo_ds if d.load_group_code}):
        job = by_group.get(group)
        if job is None:
            continue
        run_id = run_job_now(w, int(job["job_id"]), {"load_mode": "incremental"})
        started.append({"load_group": group, "job_id": job["job_id"], "run_id": run_id})
    detail = ", ".join(f"{r['load_group']} (run {r['run_id']})" for r in started) or "no demo load group has a job"
    return StepResult("demo_runs", "Start demo loads", bool(started),
                      detail + ("; follow them on the Runs page (about 5-10 minutes on serverless)" if started else ""),
                      {"runs": started})


def bundle_from_project(project: ProjectConfig, existing: ProjectBundle | None = None) -> ProjectBundle:
    """A bundle for deploy: the uploaded/demo bundle with the form's project settings, or just the project."""
    if existing is None:
        return ProjectBundle(project=project)
    data = existing.model_dump(mode="json")
    old_code = existing.project.project_code
    data["project"] = project.model_dump(mode="json")
    for key in ("source_systems", "connections", "source_system_overrides", "load_groups", "datasets",
                "dataset_columns", "dq_rules"):
        for row in data.get(key, []):
            if row.get("project_code") == old_code:
                row["project_code"] = project.project_code
    return ProjectBundle(**data)


def bundle_from_yaml_text(text: str) -> ProjectBundle:
    return ProjectBundle(**yaml.safe_load(text))


def list_volume_files(w: Any, directory: str) -> list[str]:
    """File names in a Volume directory (empty when it does not exist yet)."""
    try:
        return [e.name for e in w.files.list_directory_contents(directory) if not getattr(e, "is_directory", False)]
    except Exception:  # noqa: BLE001 - NotFound before the first drop
        return []


def drop_next_demo_file(w: Any, incoming: str, only_if_empty: bool = False,
                        folder: str = DEFAULT_DEMO_FOLDER) -> str | None:
    """Upload the next sample file of a demo folder to a file dataset's incoming folder. Returns its name."""
    existing = list_volume_files(w, incoming)
    if only_if_empty and existing:
        return None
    nxt = next_demo_file(existing, folder)
    if nxt is None:
        return None
    name, data = nxt
    w.files.create_directory(incoming)
    w.files.upload(f"{incoming}/{name}", io.BytesIO(data), overwrite=True)
    return name


def upload_files(w: Any, incoming: str, files: list[tuple[str, bytes]]) -> list[str]:
    """Drop user files into a file dataset's incoming folder (Datasets page)."""
    w.files.create_directory(incoming)
    for name, data in files:
        w.files.upload(f"{incoming}/{name}", io.BytesIO(data), overwrite=True)
    return [n for n, _ in files]
