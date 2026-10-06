# Databricks notebook source
# MAGIC %md
# MAGIC # mdif 30 — deploy batch jobs
# MAGIC Creates (or updates in place) one serverless Lakeflow Job per active load group:
# MAGIC `batch_start → process_datasets (for_each, parallel) → batch_finalize`.
# MAGIC Schedules come from `ctl.load_group.cron` and are created **paused** by default.
# MAGIC
# MAGIC **How to use:** run cell 1 once so the widgets appear, fill them in, then **Run all**.
# MAGIC The first run installs the wheel and restarts Python; the run carries on by itself.

# COMMAND ----------

# DBTITLE 1,1. Parameters (all widgets are created here)
dbutils.widgets.text("wheel_path", "/Volumes/workspace/default/mdif_upload/mdif-0.5.1-py3-none-any.whl",
                     "1. mdif wheel")
dbutils.widgets.text("project_yaml", "/Volumes/workspace/demo_meta/framework/demo.project.yaml", "2. Project YAML")
dbutils.widgets.text("notebooks_dir", "/Workspace/Shared/mdif", "3. Folder with notebooks 20/21/22")
dbutils.widgets.text("notify_emails", "", "4. Failure e-mails (comma list)")
dbutils.widgets.dropdown("schedule_paused", "true", ["true", "false"], "5. Create schedules paused")
dbutils.widgets.text("run_now_group", "", "6. Run this load group now (optional)")

# COMMAND ----------

# DBTITLE 1,2. Install mdif (with DQX) if needed
import importlib, re, subprocess, sys

_wheel = dbutils.widgets.get("wheel_path").strip()
_m = re.search(r"mdif-([0-9][^-]*)-", _wheel)
if not _m:
    raise ValueError(f"wheel_path does not look like an mdif wheel: '{_wheel}'")
_wanted = _m.group(1)
try:
    _have = importlib.import_module("mdif").__version__
except ImportError:
    _have = None
try:
    importlib.import_module("databricks.labs.dqx")
    _have_dqx = True
except ImportError:
    _have_dqx = False

if _have != _wanted or not _have_dqx:
    print(f"installing mdif {_wanted} [dq] (found mdif={_have}, dqx={'yes' if _have_dqx else 'no'})")
    subprocess.check_call([sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", f"{_wheel}[dq]"])
    dbutils.library.restartPython()
else:
    print(f"mdif {_have} with DQX already installed")

# COMMAND ----------

# DBTITLE 1,3. Resolve and check everything before deploying
# Everything is re-read from the widgets here: restartPython() above clears all Python variables.
import json
import shutil
from pathlib import Path

from databricks.sdk import WorkspaceClient

import mdif
from mdif.config.naming import Naming
from mdif.deploy.jobs import NOTEBOOKS, deploy_batch_jobs, job_name, run_job_now
from mdif.engine.orchestration import services
from mdif.metadata.repository import load_bundle_yaml

params = {k: dbutils.widgets.get(k).strip() for k in
          ["wheel_path", "project_yaml", "notebooks_dir", "notify_emails", "schedule_paused", "run_now_group"]}
w = WorkspaceClient()

problems = []
if not Path(params["wheel_path"]).is_file():
    problems.append(f"wheel not found: {params['wheel_path']}")
if not Path(params["project_yaml"]).is_file():
    problems.append(f"project YAML not found: {params['project_yaml']} (run 00_bootstrap first; it copies it there)")
nb_dir = params["notebooks_dir"].rstrip("/")
for name in NOTEBOOKS.values():
    try:
        w.workspace.get_status(f"{nb_dir}/{name}")
    except Exception:  # noqa: BLE001
        problems.append(f"notebook missing: {nb_dir}/{name} (import it from the mdif zip)")
if problems:
    raise RuntimeError("fix these before deploying:\n  - " + "\n  - ".join(problems))

project = load_bundle_yaml(Path(params["project_yaml"]).read_text()).project
naming = Naming(project)
s = services(spark, project)
groups = [g for g in s.repo.list("load_group", {"project_code": project.project_code}) if g.is_active]
if not groups:
    raise RuntimeError(f"no active load groups for '{project.project_code}' in {naming.fq_table('meta', 'load_group')}")

# Jobs use one stable wheel and YAML path inside the project's framework Volume.
stable_wheel = f"{naming.framework_volume}/{Path(params['wheel_path']).name}"
if params["wheel_path"] != stable_wheel:
    shutil.copyfile(params["wheel_path"], stable_wheel)
stable_yaml = f"{naming.framework_volume}/{project.project_code}.project.yaml"
if params["project_yaml"] != stable_yaml:
    shutil.copyfile(params["project_yaml"], stable_yaml)

print(f"mdif {mdif.__version__} | project {project.project_code} | catalog {naming.catalog}")
print(f"wheel for jobs : {stable_wheel}")
print(f"yaml for jobs  : {stable_yaml}")
print(f"notebooks      : {nb_dir}")
print("jobs to deploy :")
for g in groups:
    print(f"  {job_name(project, g.load_group_code):40s} cron={g.cron or '-':20s} concurrency={g.max_concurrency}")

# COMMAND ----------

# DBTITLE 1,4. Deploy (create or update) the jobs
emails = [e.strip() for e in params["notify_emails"].split(",") if e.strip()]
results = deploy_batch_jobs(w, project, groups, nb_dir, stable_wheel, stable_yaml, emails,
                            schedule_paused=params["schedule_paused"] == "true")
host = w.config.host.rstrip("/")
for r in results:
    r["url"] = f"{host}/jobs/{r['job_id']}"
print(json.dumps(results, indent=2))
display(spark.createDataFrame(
    [(r["load_group"], r["name"], int(r["job_id"]), r["action"], r.get("schedule") or "", r["url"]) for r in results],
    "load_group STRING, job_name STRING, job_id BIGINT, action STRING, schedule STRING, url STRING"))

# COMMAND ----------

# DBTITLE 1,5. Optionally start one load group now
group = params["run_now_group"]
if group:
    match = [r for r in results if r["load_group"] == group]
    if not match:
        raise ValueError(f"run_now_group '{group}' is not one of {[r['load_group'] for r in results]}")
    run_id = run_job_now(w, match[0]["job_id"])
    print(f"started {match[0]['name']} run {run_id}: {host}/jobs/{match[0]['job_id']}/runs/{run_id}")
else:
    print("run_now_group is empty: nothing started. Run a job from Jobs & Pipelines, or set the widget and re-run this cell.")
