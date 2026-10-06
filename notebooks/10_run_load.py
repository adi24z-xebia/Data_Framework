# Databricks notebook source
# MAGIC %md
# MAGIC # mdif 10 — run a load (source → landing → Bronze → DQX → Silver)
# MAGIC
# MAGIC Runs one batch: every active dataset of a load group (or the datasets you list), in priority order,
# MAGIC each through plan → read → land → schema drift → audit columns → Delta write → watermark, logged to
# MAGIC `ctl.batch_run` and `ctl.execution_log`, then DQX into Silver / quarantine (`dq.*` logs).
# MAGIC
# MAGIC | Widget | Meaning |
# MAGIC |---|---|
# MAGIC | `load_group` | e.g. `erp_hourly`, `files_daily`; empty + `only_datasets` empty = every batch dataset |
# MAGIC | `only_datasets` | comma list, overrides `load_group` (e.g. `partner_prices`) |
# MAGIC | `load_mode` | `incremental` (normal), `full` (force full), `reload` (window, watermark untouched) |
# MAGIC | `reload_from` / `reload_to` | reload window on the watermark column, e.g. `2026-10-01` / `2026-10-02` |

# COMMAND ----------

dbutils.widgets.text("project_yaml", "/Volumes/workspace/demo_meta/framework/demo.project.yaml", "Project YAML")
dbutils.widgets.text("wheel_path", "", "mdif wheel (interactive runs)")
dbutils.widgets.text("load_group", "", "Load group")
dbutils.widgets.text("only_datasets", "", "Only datasets (comma list)")
dbutils.widgets.dropdown("load_mode", "incremental", ["incremental", "full", "reload", "retry"], "Load mode")
dbutils.widgets.text("reload_from", "", "Reload from")
dbutils.widgets.text("reload_to", "", "Reload to")

# COMMAND ----------

import importlib, re, subprocess, sys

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

from pathlib import Path

import mdif
from mdif.config.naming import Naming
from mdif.engine.runner import run_load
from mdif.metadata.repository import load_bundle_yaml

project = load_bundle_yaml(Path(dbutils.widgets.get("project_yaml")).read_text()).project
naming = Naming(project)
only = [s.strip() for s in dbutils.widgets.get("only_datasets").split(",") if s.strip()] or None
load_group = dbutils.widgets.get("load_group").strip() or None
print(f"mdif {mdif.__version__} | project {project.project_code} | catalog {naming.catalog} | "
      f"group={load_group} only={only} mode={dbutils.widgets.get('load_mode')}")

result = run_load(
    spark, project, load_group=load_group, only=only, load_mode=dbutils.widgets.get("load_mode"),
    reload_from=dbutils.widgets.get("reload_from").strip() or None,
    reload_to=dbutils.widgets.get("reload_to").strip() or None, triggered_by="notebook",
)
s = result.summary
print(f"\nbatch {s.batch_id}: {s.status} | total={s.total} succeeded={s.succeeded} failed={s.failed} "
      f"skipped={s.skipped} swept={s.swept_orphans}")

# COMMAND ----------

# DBTITLE 1,Outcome per dataset (load + DQ)
# explicit STRING schema: a column that is None on every row (e.g. dq_status for skipped loads) cannot be inferred
rows = [{k: (str(v) if v is not None else None) for k, v in o.summary().items()} for o in result.outcomes]
if rows:
    _cols = list(rows[0].keys())
    display(spark.createDataFrame([[r.get(c) for c in _cols] for r in rows], ", ".join(f"`{c}` STRING" for c in _cols)))
else:
    display(spark.createDataFrame([("(none)",)], "dataset_id STRING"))
for a in result.alerts:
    print(f"ALERT {a['dataset_id']}: {a['status']} {a['error_category'] or ''} {(a['error_message'] or '')[:200]}")

# COMMAND ----------

# DBTITLE 1,Execution log for this batch (every attempt)
display(spark.sql(f"""
  SELECT dataset_id, attempt, status, effective_load_type, write_mode, rows_read, rows_written, rows_updated,
         watermark_from, watermark_to, duration_sec, error_category, left(error_message, 300) AS error, landing_path
  FROM {naming.fq_table('logs', 'vw_execution_latest')}
  WHERE batch_id = '{s.batch_id}' ORDER BY started_at"""))

# COMMAND ----------

# DBTITLE 1,Data quality: run summary and per-check results for this batch
display(spark.sql(f"""
  SELECT dataset_id, dq_mode, status, input_rows, valid_rows, error_rows, warning_rows, error_pct,
         checks_applied, checks_skipped, quarantine_table, skipped_detail, message
  FROM {naming.fq_table('dq', 'dq_run_log')} WHERE batch_id = '{s.batch_id}' ORDER BY dataset_id"""))
display(spark.sql(f"""
  SELECT r.dataset_id, r.check_name, r.criticality, r.dq_dimension, r.attribute, r.error_rows, r.warning_rows,
         r.pass_rate
  FROM {naming.fq_table('dq', 'check_result')} r
  JOIN {naming.fq_table('dq', 'dq_run_log')} l ON l.dq_run_id = r.dq_run_id
  WHERE l.batch_id = '{s.batch_id}' ORDER BY r.dataset_id, r.check_name"""))

# COMMAND ----------

# DBTITLE 1,Current watermarks and schema changes
display(spark.sql(f"SELECT dataset_id, watermark_value, watermark_type, recorded_at "
                  f"FROM {naming.fq_table('logs', 'vw_watermark_current')} ORDER BY dataset_id"))
display(spark.sql(f"SELECT dataset_id, change_type, column_name, old_type, new_type, action_taken, detected_at "
                  f"FROM {naming.fq_table('logs', 'schema_change_log')} ORDER BY detected_at DESC LIMIT 50"))

# COMMAND ----------

# DBTITLE 1,Row counts per layer and a preview of the first loaded dataset
from mdif.engine.writer import table_exists

def _count(fq):
    return spark.table(fq).count() if table_exists(spark, fq) else None

ds_rows = spark.sql(f"SELECT dataset_id, target_table FROM {naming.fq_table('meta', 'dataset')} ORDER BY dataset_id").collect()
counts = [{"dataset_id": r["dataset_id"],
           "landing": _count(naming.fq_table("landing", r["target_table"])),
           "bronze": _count(naming.fq_table("bronze", r["target_table"])),
           "silver": _count(naming.fq_table("silver", r["target_table"])),
           "quarantine": _count(naming.fq_table("quarantine", f"{r['target_table']}_quarantine"))} for r in ds_rows]
display(spark.createDataFrame(counts, "dataset_id STRING, landing BIGINT, bronze BIGINT, silver BIGINT, quarantine BIGINT"))

loaded = [o for o in result.outcomes if o.status in ("Succeeded", "Failed_DQ")]
if loaded:
    first = next(r for r in ds_rows if r["dataset_id"] == loaded[0].dataset_id)
    for layer, table in (("silver", first["target_table"]), ("quarantine", f"{first['target_table']}_quarantine")):
        fq = naming.fq_table(layer, table)
        if table_exists(spark, fq):
            print(f"{layer}: {fq}")
            display(spark.table(fq).limit(20))
