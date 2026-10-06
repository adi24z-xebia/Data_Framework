# Databricks notebook source
# MAGIC %md
# MAGIC # mdif 21 — process one dataset (for_each iteration)
# MAGIC Source → landing → Bronze → DQX → Silver / quarantine for one `dataset_id` inside batch `batch_id`.
# MAGIC The iteration fails (red in the job run) when the dataset ends Failed or Failed_DQ; every detail is
# MAGIC already in `ctl.execution_log` and `dq.dq_run_log` by then.

# COMMAND ----------

import importlib, re, subprocess, sys

dbutils.widgets.text("project_yaml", "/Volumes/workspace/demo_meta/framework/demo.project.yaml", "Project YAML")
dbutils.widgets.text("wheel_path", "", "mdif wheel")
wheel = dbutils.widgets.get("wheel_path").strip()
wanted = re.search(r"mdif-([0-9][^-]*)-", wheel).group(1) if wheel else None
try:
    have = importlib.import_module("mdif").__version__
except ImportError:
    have = None
try:
    importlib.import_module("databricks.labs.dqx")
    have_dqx = True
except ImportError:
    have_dqx = False
if have is None or not have_dqx or (wanted and have != wanted):
    if not wheel:
        raise RuntimeError("mdif (with DQX) is not installed: set the wheel_path parameter")
    print(f"installing mdif {wanted} [dq] (found mdif={have}, dqx={'yes' if have_dqx else 'no'})")
    # [dq] pulls the pinned databricks-labs-dqx; --upgrade replaces an older mdif in place
    subprocess.check_call([sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", f"{wheel}[dq]"])
    dbutils.library.restartPython()

# COMMAND ----------

for name, default in [("dataset_id", ""), ("batch_id", ""), ("load_mode", "incremental"), ("reload_from", ""),
                      ("reload_to", ""), ("job_id", ""), ("job_run_id", ""), ("task_run_id", "")]:
    dbutils.widgets.text(name, default)
w = {k: dbutils.widgets.get(k).strip() or None for k in
     ["project_yaml", "dataset_id", "batch_id", "load_mode", "reload_from", "reload_to", "job_id", "job_run_id",
      "task_run_id"]}
if not (w["dataset_id"] and w["batch_id"]):
    raise ValueError("dataset_id and batch_id are required (the job passes them; set both to run by hand)")

import json
from pathlib import Path

from mdif.engine.orchestration import process_dataset, services
from mdif.metadata.repository import load_bundle_yaml

project = load_bundle_yaml(Path(w["project_yaml"]).read_text()).project
s = services(spark, project, job_id=w["job_id"], job_run_id=w["job_run_id"], task_run_id=w["task_run_id"])
out = process_dataset(spark, s, w["batch_id"], w["dataset_id"], w["load_mode"] or "incremental",
                      w["reload_from"], w["reload_to"])

result = out.summary() if out else {"dataset_id": w["dataset_id"], "status": "Skipped", "message": "empty batch"}
print(json.dumps(result, indent=2, default=str))
if out is not None and out.failed:
    raise RuntimeError(f"{w['dataset_id']} ended {out.status}: {result.get('error_category') or ''} "
                       f"{(result.get('message') or '')[:500]}")
dbutils.notebook.exit(json.dumps(result, default=str))
