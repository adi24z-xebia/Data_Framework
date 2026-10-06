# Databricks notebook source
# MAGIC %md
# MAGIC # mdif 22 — batch finalize (job task, run_if ALL_DONE)
# MAGIC Sweeps attempts still marked Running (a task died or was cancelled) to Failed, rolls the batch up to
# MAGIC Succeeded / PartialFailure / Failed, and lists datasets with `alert_on_failure`. Fails the task when the
# MAGIC batch did not fully succeed, so the job's failure e-mail fires.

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

for name, default in [("batch_id", ""), ("job_id", ""), ("job_run_id", ""), ("fail_on_error", "true")]:
    dbutils.widgets.text(name, default)
w = {k: dbutils.widgets.get(k).strip() or None for k in ["project_yaml", "batch_id", "job_id", "job_run_id", "fail_on_error"]}

from pathlib import Path

from mdif.engine.orchestration import batch_finalize, services
from mdif.metadata.repository import load_bundle_yaml

project = load_bundle_yaml(Path(w["project_yaml"]).read_text()).project
s = services(spark, project, job_id=w["job_id"], job_run_id=w["job_run_id"])
end = batch_finalize(s, w["batch_id"])
sm = end.summary
print(f"batch {sm.batch_id}: {sm.status} | total={sm.total} succeeded={sm.succeeded} failed={sm.failed} "
      f"failed_dq={sm.failed_dq} skipped={sm.skipped} swept={sm.swept_orphans}")
for a in end.alerts:
    print(f"ALERT {a['dataset_id']} -> {a['target_table']}: {a['status']} {a['error_category'] or ''} "
          f"{(a['error_message'] or '')[:300]}")
if (w["fail_on_error"] or "true") == "true" and str(sm.status) != "Succeeded":
    raise RuntimeError(f"batch {sm.batch_id} ended {sm.status}: {sm.failed} failed, {sm.failed_dq} failed DQ")
