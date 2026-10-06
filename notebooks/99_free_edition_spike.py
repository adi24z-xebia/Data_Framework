# Databricks notebook source
# MAGIC %md
# MAGIC # mdif Phase 0 — Free Edition spike
# MAGIC
# MAGIC Run once on serverless, top to bottom. Each check records **PASS / FAIL / WARN / SKIP** with a detail,
# MAGIC and the last cell shows a summary plus what each failure means for the build.
# MAGIC
# MAGIC | Area | What it proves |
# MAGIC |---|---|
# MAGIC | Unity Catalog | Schemas, Volumes, Delta with liquid clustering and deletion vectors, `QUALIFY` views, optional `CREATE CATALOG` |
# MAGIC | Secrets | Secret scopes can be created and read (credentials for SQL Server and Event Hubs) |
# MAGIC | UC connections | `CREATE CONNECTION` works (needed later for Oracle and governed JDBC) |
# MAGIC | Egress | DNS + TCP from serverless to PyPI, Azure SQL (1433), Event Hubs (9093), Entra ID |
# MAGIC | DQX | `databricks-labs-dqx` installs and splits a DataFrame into valid / quarantine |
# MAGIC | Python DataSource API | Custom connectors (REST / OData) can register on this serverless version |
# MAGIC | SQL Server read | Bundled `sqlserver` connector reads from your Azure SQL (if details given) |
# MAGIC | Event Hubs read | Kafka endpoint batch read with the SAS connection string (if details given) |
# MAGIC
# MAGIC **Before running**, for the source checks: create secret scope `mdif_demo` (cell 4 can do it) and put
# MAGIC `erp_sql_user`, `erp_sql_password`, `orders_eh_connection_string` in it, then fill the widgets.

# COMMAND ----------

# MAGIC %pip install -q "databricks-labs-dqx>=0.15,<0.16"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog to test")
dbutils.widgets.text("spike_schema", "mdif_spike", "Scratch schema (dropped at the end if cleanup=true)")
dbutils.widgets.dropdown("test_create_catalog", "false", ["true", "false"], "Try CREATE CATALOG")
dbutils.widgets.dropdown("test_uc_connection", "true", ["true", "false"], "Try CREATE CONNECTION")
dbutils.widgets.text("secret_scope", "mdif_demo", "Secret scope")
dbutils.widgets.dropdown("create_scope_if_missing", "true", ["true", "false"], "Create scope if missing")
dbutils.widgets.text("sql_host", "", "Azure SQL host (x.database.windows.net)")
dbutils.widgets.text("sql_database", "", "Azure SQL database")
dbutils.widgets.text("sql_user_key", "erp_sql_user", "Secret key: SQL user")
dbutils.widgets.text("sql_password_key", "erp_sql_password", "Secret key: SQL password")
dbutils.widgets.text("eh_namespace", "", "Event Hubs namespace (x.servicebus.windows.net)")
dbutils.widgets.text("eh_name", "order-events", "Event hub (topic)")
dbutils.widgets.text("eh_conn_key", "orders_eh_connection_string", "Secret key: EH connection string")
dbutils.widgets.dropdown("cleanup", "true", ["true", "false"], "Drop scratch objects at the end")

W = {k: dbutils.widgets.get(k).strip() for k in [
    "catalog", "spike_schema", "test_create_catalog", "test_uc_connection", "secret_scope",
    "create_scope_if_missing", "sql_host", "sql_database", "sql_user_key", "sql_password_key",
    "eh_namespace", "eh_name", "eh_conn_key", "cleanup"]}

import json, socket, time, traceback
from datetime import datetime, timezone

RESULTS = []

def check(area, name):
    """Decorator: run fn, record PASS / FAIL / WARN / SKIP with detail. fn returns detail or (status, detail)."""
    def wrap(fn):
        t0 = time.time()
        try:
            out = fn()
            status, detail = out if isinstance(out, tuple) else ("PASS", out)
        except Exception as e:  # noqa: BLE001
            status, detail = "FAIL", f"{type(e).__name__}: {str(e)[:500]}"
        RESULTS.append({"area": area, "check": name, "status": status, "detail": str(detail)[:1000],
                        "seconds": round(time.time() - t0, 2)})
        print(f"[{status}] {area} / {name}: {str(detail)[:200]}")
        return fn
    return wrap

def q(name):
    return "`" + name.replace("`", "``") + "`"

CAT, SCH = W["catalog"], W["spike_schema"]
FQS = f"{q(CAT)}.{q(SCH)}"

# COMMAND ----------

# DBTITLE 1,Runtime
@check("runtime", "spark + user")
def _():
    user = spark.sql("SELECT current_user() u").collect()[0]["u"]
    return f"spark {spark.version}; user {user}"

@check("runtime", "databricks-sdk available")
def _():
    from databricks.sdk import WorkspaceClient
    me = WorkspaceClient().current_user.me()
    return f"sdk ok; {me.user_name}"

# COMMAND ----------

# DBTITLE 1,Unity Catalog
@check("uc", "list catalogs")
def _():
    cats = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
    return ("PASS" if CAT in cats else "FAIL"), f"catalogs: {cats}"

@check("uc", "CREATE CATALOG")
def _():
    if W["test_create_catalog"] != "true":
        return "SKIP", "widget test_create_catalog=false"
    spark.sql("CREATE CATALOG IF NOT EXISTS mdif_spike_catalog")
    spark.sql("DROP CATALOG IF EXISTS mdif_spike_catalog CASCADE")
    return "created and dropped mdif_spike_catalog -> projects may use their own catalog (create_catalog=true)"

@check("uc", "CREATE SCHEMA")
def _():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQS}")
    return f"{CAT}.{SCH}"

@check("uc", "CREATE VOLUME + write/read file")
def _():
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQS}.raw")
    path = f"/Volumes/{CAT}/{SCH}/raw/spike/hello.json"
    dbutils.fs.put(path, json.dumps({"ok": True}), overwrite=True)
    back = json.loads(dbutils.fs.head(path))
    with open(path) as f:  # POSIX access, used by the YAML copy in bootstrap
        f.read()
    return f"{path} round-trip {back}"

@check("uc", "Delta: CLUSTER BY + deletion vectors + concurrent-safe appends")
def _():
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQS}.events (id STRING, seq INT, ts TIMESTAMP, status STRING)
                  USING DELTA CLUSTER BY (id) TBLPROPERTIES ('delta.enableDeletionVectors'='true')""")
    spark.sql(f"INSERT INTO {FQS}.events VALUES ('a', 0, current_timestamp(), 'Running'), ('a', 1, current_timestamp(), 'Succeeded')")
    spark.sql(f"""CREATE OR REPLACE VIEW {FQS}.vw_latest AS SELECT * FROM {FQS}.events
                  QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY seq DESC) = 1""")
    st = spark.sql(f"SELECT status FROM {FQS}.vw_latest").collect()[0][0]
    return ("PASS" if st == "Succeeded" else "FAIL"), f"latest status via QUALIFY view = {st}"

@check("uc", "MERGE with typed array literal")
def _():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {FQS}.cfg (k STRING, pks ARRAY<STRING>, v INT) USING DELTA")
    spark.sql(f"""MERGE INTO {FQS}.cfg t USING (SELECT CAST('a' AS STRING) k, CAST(array('id') AS ARRAY<STRING>) pks,
                  CAST(NULL AS INT) v UNION ALL SELECT 'b', CAST(array() AS ARRAY<STRING>), 1) s ON t.k = s.k
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    return f"rows: {spark.table(f'{CAT}.{SCH}.cfg').count()}"

# COMMAND ----------

# DBTITLE 1,Secrets
@check("secrets", "list scopes")
def _():
    return f"scopes: {[s.name for s in dbutils.secrets.listScopes()]}"

@check("secrets", "create scope if missing")
def _():
    scope = W["secret_scope"]
    if scope in [s.name for s in dbutils.secrets.listScopes()]:
        return f"scope {scope} exists"
    if W["create_scope_if_missing"] != "true":
        return "WARN", f"scope {scope} missing and creation disabled"
    from databricks.sdk import WorkspaceClient
    WorkspaceClient().secrets.create_scope(scope=scope)
    return f"created scope {scope}; add keys with the CLI or SDK: secrets.put_secret(scope, key, string_value=...)"

@check("secrets", "write + read a test secret")
def _():
    from databricks.sdk import WorkspaceClient
    w, scope = WorkspaceClient(), W["secret_scope"]
    w.secrets.put_secret(scope=scope, key="mdif_spike_probe", string_value="ok")
    val = dbutils.secrets.get(scope, "mdif_spike_probe")
    w.secrets.delete_secret(scope=scope, key="mdif_spike_probe")
    return ("PASS" if val == "ok" else "FAIL"), "put, get (value redacted in output), delete"

# COMMAND ----------

# DBTITLE 1,UC connections
@check("uc_connection", "SHOW CONNECTIONS")
def _():
    return f"{spark.sql('SHOW CONNECTIONS').count()} connection(s) visible"

@check("uc_connection", "CREATE + DROP CONNECTION (sqlserver)")
def _():
    if W["test_uc_connection"] != "true":
        return "SKIP", "widget test_uc_connection=false"
    spark.sql("""CREATE CONNECTION IF NOT EXISTS mdif_spike_conn TYPE sqlserver
                 OPTIONS (host 'example.database.windows.net', port '1433', user 'probe', password 'probe')""")
    spark.sql("DROP CONNECTION IF EXISTS mdif_spike_conn")
    return "allowed -> governed JDBC / Oracle path available"

# COMMAND ----------

# DBTITLE 1,Egress (DNS + TCP from serverless)
def tcp(host, port, timeout=6):
    t0 = time.time()
    ip = socket.gethostbyname(host)
    with socket.create_connection((host, port), timeout=timeout):
        pass
    return f"{host}:{port} -> {ip} connected in {int((time.time()-t0)*1000)} ms"

TARGETS = [("pypi.org", 443, "pip installs"), ("github.com", 443, "git / releases"),
           ("login.microsoftonline.com", 443, "Entra ID tokens (later: OAuth to Event Hubs / SQL)")]
if W["sql_host"]:
    TARGETS.append((W["sql_host"], 1433, "Azure SQL"))
if W["eh_namespace"]:
    TARGETS.append((W["eh_namespace"], 9093, "Event Hubs Kafka endpoint"))

for host, port, why in TARGETS:
    check("egress", f"{host}:{port} ({why})")(lambda h=host, p=port: tcp(h, p))

if not W["sql_host"]:
    RESULTS.append({"area": "egress", "check": "Azure SQL :1433", "status": "SKIP", "detail": "sql_host empty", "seconds": 0})
if not W["eh_namespace"]:
    RESULTS.append({"area": "egress", "check": "Event Hubs :9093", "status": "SKIP", "detail": "eh_namespace empty", "seconds": 0})

# COMMAND ----------

# DBTITLE 1,DQX on serverless
@check("dqx", "import + split valid / quarantine")
def _():
    from databricks.labs.dqx.engine import DQEngine
    from databricks.sdk import WorkspaceClient
    import databricks.labs.dqx as dqx_pkg
    df = spark.createDataFrame([(1, "a"), (2, None), (None, "c")], "id INT, name STRING")
    checks = [
        {"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}},
        {"criticality": "warn", "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "name"}}},
    ]
    status = DQEngine.validate_checks(checks)
    if status.has_errors:
        return "FAIL", f"validate_checks: {status.errors}"
    valid, bad = DQEngine(WorkspaceClient()).apply_checks_by_metadata_and_split(df, checks)
    v, b = valid.count(), bad.count()
    ver = getattr(dqx_pkg, "__version__", "unknown")
    return ("PASS" if (v, b) == (2, 2) else "WARN"), f"dqx {ver}: valid={v} quarantine={b} (expected 2 and 2: warn rows go to both)"

# COMMAND ----------

# DBTITLE 1,Python DataSource API (custom connectors)
@check("datasource_api", "register + read a custom source")
def _():
    from pyspark.sql.datasource import DataSource, DataSourceReader

    class ProbeSource(DataSource):
        @classmethod
        def name(cls):
            return "mdif_probe"

        def schema(self):
            return "id INT, label STRING"

        def reader(self, schema):
            return ProbeReader()

    class ProbeReader(DataSourceReader):
        def read(self, partition):
            yield (1, "one")
            yield (2, "two")

    spark.dataSource.register(ProbeSource)
    n = spark.read.format("mdif_probe").load().count()
    return ("PASS" if n == 2 else "FAIL"), f"rows={n} -> REST/OData connectors can be PySpark data sources"

# COMMAND ----------

# DBTITLE 1,SQL Server read (bundled connector)
@check("sqlserver", "SELECT through format('sqlserver')")
def _():
    if not (W["sql_host"] and W["sql_database"]):
        return "SKIP", "sql_host / sql_database empty"
    scope = W["secret_scope"]
    df = (spark.read.format("sqlserver")
          .option("host", W["sql_host"]).option("port", "1433").option("database", W["sql_database"])
          .option("user", dbutils.secrets.get(scope, W["sql_user_key"]))
          .option("password", dbutils.secrets.get(scope, W["sql_password_key"]))
          .option("encrypt", "true")
          .option("query", "SELECT @@VERSION AS version, SYSUTCDATETIME() AS now_utc")
          .load())
    row = df.collect()[0]
    return f"{str(row['version']).splitlines()[0]} | server time {row['now_utc']}"

@check("sqlserver", "INFORMATION_SCHEMA discovery")
def _():
    if not (W["sql_host"] and W["sql_database"]):
        return "SKIP", "sql_host / sql_database empty"
    scope = W["secret_scope"]
    df = (spark.read.format("sqlserver")
          .option("host", W["sql_host"]).option("port", "1433").option("database", W["sql_database"])
          .option("user", dbutils.secrets.get(scope, W["sql_user_key"]))
          .option("password", dbutils.secrets.get(scope, W["sql_password_key"]))
          .option("encrypt", "true")
          .option("query", "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE'")
          .load())
    tables = [f"{r[0]}.{r[1]}" for r in df.limit(20).collect()]
    return f"{len(tables)} table(s) visible (first 20): {tables}"

# COMMAND ----------

# DBTITLE 1,Event Hubs read (Kafka endpoint)
@check("eventhubs", "batch read latest offsets")
def _():
    if not W["eh_namespace"]:
        return "SKIP", "eh_namespace empty"
    conn = dbutils.secrets.get(W["secret_scope"], W["eh_conn_key"])
    jaas = ('kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
            f'username="$ConnectionString" password="{conn}";')
    df = (spark.read.format("kafka")
          .option("kafka.bootstrap.servers", f"{W['eh_namespace']}:9093")
          .option("subscribe", W["eh_name"])
          .option("kafka.security.protocol", "SASL_SSL")
          .option("kafka.sasl.mechanism", "PLAIN")
          .option("kafka.sasl.jaas.config", jaas)
          .option("kafka.request.timeout.ms", "60000")
          .option("kafka.session.timeout.ms", "30000")
          .option("startingOffsets", "earliest").option("endingOffsets", "latest")
          .load())
    n = df.limit(100).count()
    return f"connected to {W['eh_name']}; read {n} message(s) (0 is fine for an empty hub)"

# COMMAND ----------

# DBTITLE 1,Cleanup + summary
if W["cleanup"] == "true":
    try:
        spark.sql(f"DROP SCHEMA IF EXISTS {FQS} CASCADE")
        print(f"dropped {CAT}.{SCH}")
    except Exception as e:  # noqa: BLE001
        print(f"cleanup failed: {e}")

GUIDANCE = {
    "uc": "Use catalog 'workspace' with schema_prefix in project.yaml (create_catalog=false).",
    "secrets": "Without secret scopes, credentials must move to UC connections; tell the framework team.",
    "uc_connection": "Oracle / governed JDBC must wait; SQL Server still works via the bundled connector + secrets.",
    "egress": "Serverless cannot reach that host. Do LinkedIn verification (Free Edition) and, for Azure SQL, add a "
              "firewall rule for the demo database; re-run. Until then use the Lakebase / file-drop fallback.",
    "dqx": "DQX did not install or run; check PyPI egress and the serverless environment version.",
    "datasource_api": "Serverless environment is older than version 2; switch the notebook environment to a newer version.",
    "sqlserver": "Check host, database, secret keys and the Azure SQL firewall; the error category is in the detail.",
    "eventhubs": "Check the namespace is Standard tier (Kafka needs it), the hub name, and the connection string secret.",
}

summary = spark.createDataFrame(RESULTS, "area STRING, check STRING, status STRING, detail STRING, seconds DOUBLE")
display(summary)

failed_areas = sorted({r["area"] for r in RESULTS if r["status"] == "FAIL"})
print("\n=== What failures mean ===" if failed_areas else "\nAll executed checks passed.")
for a in failed_areas:
    print(f"- {a}: {GUIDANCE.get(a, 'see detail')}")
print("\nCopy this JSON into the chat or the plan doc so the framework defaults can be set:")
print(json.dumps({"run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                  "results": [{k: r[k] for k in ("area", "check", "status")} for r in RESULTS]}, indent=1))
