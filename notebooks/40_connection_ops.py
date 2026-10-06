# Databricks notebook source
# MAGIC %md
# MAGIC # mdif 40 — connection operations (run by the control-plane app)
# MAGIC Runs on serverless so it tests the **real network path** from Databricks to the source:
# MAGIC `test` (connect + SELECT 1), `discover` (tables, columns, keys, suggested watermark) and
# MAGIC `preview` (first rows of one object). Results go to `ctl.connection_test_log`, and large results to a
# MAGIC JSON file in the framework Volume; the notebook exit value is a small JSON summary the app reads.

# COMMAND ----------

dbutils.widgets.text("wheel_path", "", "mdif wheel")
dbutils.widgets.text("project_yaml", "", "Project YAML")
dbutils.widgets.text("operation", "test", "test | discover | preview")
dbutils.widgets.text("connection_id", "", "Connection id")
dbutils.widgets.text("pattern", "", "Schema LIKE pattern (discover)")
dbutils.widgets.text("source_schema", "", "Schema (preview)")
dbutils.widgets.text("source_object", "", "Object (preview)")
dbutils.widgets.text("request_id", "", "Request id (names the output file)")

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

import json
import time
import uuid
from dataclasses import asdict
from pathlib import Path

from mdif.config.enums import LoadType
from mdif.config.models import DatasetConfig
from mdif.config.naming import Naming
from mdif.connectors.base import ReadRequest, get_connector
from mdif.engine.orchestration import services
from mdif.logging.error_classifier import classify
from mdif.metadata.repository import load_bundle_yaml

p = {k: dbutils.widgets.get(k).strip() for k in
     ["project_yaml", "operation", "connection_id", "pattern", "source_schema", "source_object", "request_id"]}
project = load_bundle_yaml(Path(p["project_yaml"]).read_text()).project
naming = Naming(project)
s = services(spark, project)
request_id = p["request_id"] or str(uuid.uuid4())
out_path = f"{naming.framework_volume}/ops/{request_id}.json"
Path(out_path).parent.mkdir(parents=True, exist_ok=True)

result = {"operation": p["operation"], "connection_id": p["connection_id"], "request_id": request_id}
t0 = time.monotonic()
try:
    conn = s.repo.get_connection(p["connection_id"])
    connector = get_connector(conn, spark, project=project)
    if p["operation"] == "test":
        tr = connector.test_connection()
        result.update(ok=tr.ok, message=tr.message, latency_ms=tr.latency_ms, details=tr.details)
    elif p["operation"] == "discover":
        objects = connector.discover(p["pattern"] or None)
        Path(out_path).write_text(json.dumps([asdict(o) for o in objects], default=str))
        result.update(ok=True, message=f"{len(objects)} object(s) found", count=len(objects), output_path=out_path)
    elif p["operation"] == "preview":
        ds = DatasetConfig(project_code=project.project_code, dataset_id="preview", source_system_code="preview",
                           connection_id=conn.connection_id, source_schema=p["source_schema"] or None,
                           source_object=p["source_object"], load_type="FULL")
        read = connector.read_batch(ReadRequest(ds, LoadType.FULL, landing_incoming_path=naming.landing_incoming_path(ds)))
        if read.df is None:
            rows, cols = [], []
        else:
            df = read.df.limit(20)
            cols = [{"name": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields]
            rows = [{k: (None if v is None else str(v)) for k, v in r.asDict().items()} for r in df.collect()]
        Path(out_path).write_text(json.dumps({"columns": cols, "rows": rows}, default=str))
        result.update(ok=True, message=f"{len(rows)} row(s)", output_path=out_path)
    else:
        raise ValueError(f"unknown operation '{p['operation']}'")
except Exception as exc:  # noqa: BLE001 - reported back to the app, never raised
    info = classify(exc)
    result.update(ok=False, message=f"{info.category}: {info.message[:1500]}", category=str(info.category))

result["latency_ms"] = result.get("latency_ms") or int((time.monotonic() - t0) * 1000)
try:
    s.logger.record_connection_test(p["connection_id"], p["operation"], "ok" if result["ok"] else "failed",
                                    result["latency_ms"], str(result.get("message"))[:2000], result.get("details"))
except Exception as exc:  # noqa: BLE001
    print(f"could not write connection_test_log: {exc}")
print(json.dumps(result, indent=2, default=str))
dbutils.notebook.exit(json.dumps(result, default=str))
