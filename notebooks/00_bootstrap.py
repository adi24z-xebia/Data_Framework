# Databricks notebook source
# MAGIC %md
# MAGIC # mdif 00 — bootstrap a project
# MAGIC
# MAGIC Creates (or upgrades) everything a project needs: schemas, Volumes, control + log + DQ tables,
# MAGIC views, the project row and the core DQ rule library. Optionally imports the project YAML
# MAGIC (connections, datasets, load groups). Safe to re-run: every step is idempotent.
# MAGIC
# MAGIC Run it from a job (the wheel is a job dependency) or interactively: set `wheel_path` and it is
# MAGIC installed on first run.

# COMMAND ----------

dbutils.widgets.text("bundle_path", "/Workspace/Shared/mdif/demo/project.yaml", "Project YAML (workspace file or Volume)")
dbutils.widgets.text("wheel_path", "", "mdif wheel (only for interactive runs)")
dbutils.widgets.dropdown("import_config", "true", ["true", "false"], "Import connections/datasets from YAML")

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

import json
from pathlib import Path

import mdif
from mdif.bootstrap import bootstrap
from mdif.config.naming import LAYERS, Naming
from mdif.metadata.executor import SparkExecutor
from mdif.metadata.repository import MetadataRepository, load_bundle_yaml

bundle_path = dbutils.widgets.get("bundle_path").strip()
bundle = load_bundle_yaml(Path(bundle_path).read_text(encoding="utf-8"))
naming = Naming(bundle.project)
executor = SparkExecutor(spark)
print(f"mdif {mdif.__version__} | project={bundle.project.project_code} | catalog={naming.catalog} "
      f"| schemas={[naming.schema(l) for l in ('meta', 'landing', 'bronze', 'dq', 'quarantine', 'silver')]}")

# COMMAND ----------

report = bootstrap(executor, bundle.project)
print(json.dumps(report.as_dict(), indent=2, default=str))

# COMMAND ----------

if dbutils.widgets.get("import_config") == "true":
    repo = MetadataRepository(executor, naming, framework_version=mdif.__version__)
    results = repo.import_bundle(bundle, source="yaml")
    print(json.dumps({k: vars(v) for k, v in results.items()}, indent=2))

    # demo data: seed the demo ERP source tables and drop the first demo file (demo project only)
    import os
    from mdif.demo import demo_folder, demo_schema, is_demo_connection, is_demo_file_dataset, next_demo_file, seed_demo_source

    for c in bundle.connections:
        if is_demo_connection(c) and c.is_active:
            print(f"demo source {c.database}.{demo_schema(c)}:", seed_demo_source(executor, str(c.database), demo_schema(c)))
    for d in bundle.datasets:
        if is_demo_file_dataset(d):
            incoming = naming.landing_incoming_path(d)
            os.makedirs(incoming, exist_ok=True)
            if not [f for f in os.listdir(incoming) if not f.startswith(".")]:
                name, data = next_demo_file([], demo_folder(d))
                Path(incoming, name).write_bytes(data)
                print(f"dropped demo file {incoming}/{name}")

# keep a copy of the applied YAML next to the framework artifacts
target = f"{naming.framework_volume}/{bundle.project.project_code}.project.yaml"
Path(target).write_text(Path(bundle_path).read_text(encoding="utf-8"), encoding="utf-8")
print(f"copied project YAML to {target}")

# COMMAND ----------

display(spark.sql(f"SELECT version, name, applied_at, framework_version FROM {naming.fq_table('meta', '_schema_version')} ORDER BY version"))
display(spark.sql(f"SELECT dataset_id, connection_id, load_type, write_mode, target_table, dq_mode, config_version "
                  f"FROM {naming.fq_table('meta', 'dataset')} ORDER BY load_sequence, dataset_id"))
