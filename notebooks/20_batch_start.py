# Databricks notebook source
# MAGIC %md
# MAGIC # mdif 20 — batch start (job task)
# MAGIC Starts a batch, picks the datasets of the load group (or `only_datasets`, or retryable failures when
# MAGIC `load_mode=retry`) in priority order, and publishes `batch_id` and `datasets` as task values for the
# MAGIC `for_each` task. Parameters come from the job; defaults let you run it by hand.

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

for name, default in [("load_group", ""), ("load_mode", "incremental"), ("only_datasets", ""), ("reload_from", ""),
                      ("reload_to", ""), ("job_id", ""), ("job_run_id", "")]:
    dbutils.widgets.text(name, default)
w = {k: dbutils.widgets.get(k).strip() or None for k in
     ["project_yaml", "load_group", "load_mode", "only_datasets", "reload_from", "reload_to", "job_id", "job_run_id"]}

from pathlib import Path

from mdif.engine.orchestration import batch_start, services
from mdif.metadata.repository import load_bundle_yaml

project = load_bundle_yaml(Path(w["project_yaml"]).read_text()).project
s = services(spark, project, job_id=w["job_id"], job_run_id=w["job_run_id"])
only = [x.strip() for x in (w["only_datasets"] or "").split(",") if x.strip()] or None
start = batch_start(s, w["load_group"], only, w["load_mode"] or "incremental",
                    triggered_by="job" if w["job_run_id"] else "notebook",
                    reload_from=w["reload_from"], reload_to=w["reload_to"])

dbutils.jobs.taskValues.set(key="batch_id", value=start.batch_id)
dbutils.jobs.taskValues.set(key="datasets", value=start.task_value_datasets)
print(f"batch {start.batch_id}: {len(start.datasets)} dataset(s) {start.datasets}; streams left out: {start.skipped_streams}")
