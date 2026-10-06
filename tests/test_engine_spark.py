"""Engine tests on a local Spark session (no Delta, no Databricks).

Delta writes are faked with an in-memory table; everything else (audit columns, drift, landing to
Parquet, file reads with _metadata, ingest orchestration and logging) runs for real.
"""
from datetime import datetime

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from mdif.config.enums import ExecutionStatus, LoadMode, LoadType, SchemaDriftAction, WriteMode  # noqa: E402
from mdif.config.models import ConnectionConfig, DatasetConfig, ProjectConfig  # noqa: E402
from mdif.config.naming import Naming  # noqa: E402
from mdif.connectors.base import ReadResult  # noqa: E402
from mdif.connectors.files import FilesConnector  # noqa: E402
from mdif.engine import ingest as ingest_mod  # noqa: E402
from mdif.engine.audit import add_audit_columns, sanitize_columns  # noqa: E402
from mdif.engine.drift import SchemaDriftError, apply_drift_policy, compare  # noqa: E402
from mdif.engine.ingest import IngestContext, Ingestor  # noqa: E402
from mdif.engine.landing import LandedSlice, land_to_volume, read_manifest  # noqa: E402
from mdif.engine.writer import WriteMetrics  # noqa: E402
from mdif.logging.run_logger import RunLogger  # noqa: E402
from mdif.metadata.executor import RecordingExecutor  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("mdif-tests")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


# ------------------------------------------------------------------------------ audit + sanitize
def test_sanitize_columns(spark):
    df = spark.createDataFrame([(1, 2, 3, 4, 5)],
                               "`Order Date` INT, `a,b` INT, `order_date` INT, `_mdif_watermark` INT, `(x)` INT")
    out, renames = sanitize_columns(df)
    assert out.columns == ["Order_Date", "a_b", "order_date_1", "_mdif_watermark", "_x"]
    assert renames == {"Order Date": "Order_Date", "a,b": "a_b", "order_date": "order_date_1", "(x)": "_x"}


def test_audit_columns_and_hash_semantics(spark):
    df = spark.createDataFrame([(1, "a", None), (1, "a", ""), (2, None, "x")], "id INT, name STRING, note STRING")
    out = add_audit_columns(df.withColumn("_mdif_watermark", df.id), batch_id="b1", execution_id="e1",
                            load_type="FULL", source_system_code="erp", source_object="sales.orders",
                            source_database=None)
    rows = out.collect()
    assert {"_ingested_at", "_batch_id", "_execution_id", "_record_hash", "_source_database"} <= set(out.columns)
    assert rows[0]["_batch_id"] == "b1" and rows[0]["_source_object"] == "sales.orders"
    hashes = [r["_record_hash"] for r in rows]
    assert len(set(hashes)) == 3, "NULL and '' must hash differently"
    again = add_audit_columns(df, batch_id="b2", execution_id="e2", load_type="FULL", source_system_code="erp",
                              source_object="x", source_database=None).collect()
    assert again[0]["_record_hash"] == hashes[0], "hash ignores audit and _mdif_ columns"


# ------------------------------------------------------------------------------ drift
def test_drift_compare_and_policies(spark):
    target = spark.createDataFrame([], "id INT, amount DOUBLE, old_col STRING, _batch_id STRING").schema
    src = spark.createDataFrame([(1, "12.5", "n")], "id INT, amount STRING, new_col STRING")
    changes = {(c["change_type"], c["column_name"]) for c in compare(src.schema, target)}
    assert changes == {("added", "new_col"), ("type_changed", "amount"), ("removed", "old_col")}

    warn = apply_drift_policy(src, target, SchemaDriftAction.WARN, WriteMode.APPEND, LoadType.INCREMENTAL)
    assert warn.write_options == {"mergeSchema": "true"} and warn.action_taken == "merged"
    assert dict(warn.df.dtypes)["amount"] == "double" and warn.df.collect()[0]["amount"] == 12.5

    ign = apply_drift_policy(src, target, SchemaDriftAction.IGNORE, WriteMode.APPEND, LoadType.INCREMENTAL)
    assert "new_col" not in ign.df.columns

    with pytest.raises(SchemaDriftError, match="FAIL"):
        apply_drift_policy(src, target, SchemaDriftAction.FAIL, WriteMode.APPEND, LoadType.INCREMENTAL)
    with pytest.raises(SchemaDriftError, match="FULL overwrite"):
        apply_drift_policy(src, target, SchemaDriftAction.EVOLVE, WriteMode.MERGE, LoadType.INCREMENTAL)
    ev = apply_drift_policy(src, target, SchemaDriftAction.EVOLVE, WriteMode.OVERWRITE, LoadType.FULL)
    assert ev.write_options == {"overwriteSchema": "true"}


def test_drift_no_target_and_column_count(spark):
    src = spark.createDataFrame([(1, "a")], "id INT, name STRING")
    assert not apply_drift_policy(src, None, SchemaDriftAction.FAIL, WriteMode.APPEND, LoadType.FULL).has_changes
    with pytest.raises(SchemaDriftError):
        apply_drift_policy(src, None, SchemaDriftAction.FAIL, WriteMode.APPEND, LoadType.FULL, expected_column_count=3)


# ------------------------------------------------------------------------------ landing + files
def test_land_batch_parquet_and_manifest(spark, tmp_path):
    df = spark.createDataFrame([(1, "a"), (2, "b")], "`Order Id` INT, name STRING")
    path = str(tmp_path / "erp" / "orders" / "2026" / "10" / "05" / "exec1")
    landed = land_to_volume(spark, df, path, "parquet", {"dataset_id": "orders", "execution_id": "exec1"})
    assert landed.rows == 2 and landed.df.columns == ["Order_Id", "name"]
    m = read_manifest(path)
    assert m["rows"] == 2 and m["renamed_columns"] == {"Order Id": "Order_Id"} and m["format"] == "parquet"


def test_files_connector_full_read_and_skip(spark, tmp_path):
    incoming = tmp_path / "partner" / "prices" / "incoming"
    conn = ConnectionConfig(project_code="demo", connection_id="partner_files", connector_type="files",
                            auth_type="none")
    ds = DatasetConfig(project_code="demo", dataset_id="partner_prices", source_system_code="partner",
                       connection_id="partner_files", source_object="prices", load_type="FULL",
                       connector_options={"format": "csv", "header": True})
    fc = FilesConnector(conn, spark, secrets=lambda s, k: "")
    from mdif.connectors.base import ReadRequest
    req = ReadRequest(ds, LoadType.FULL, landing_incoming_path=str(incoming))
    assert fc.read_batch(req).df is None  # folder missing -> skip
    incoming.mkdir(parents=True)
    (incoming / "prices_2026-10-01.csv").write_text("sku,price\nA,1.50\nB,2.00\n")
    res = fc.read_batch(req)
    rows = res.df.collect()
    assert len(rows) == 2 and rows[0]["_source_file"].endswith("prices_2026-10-01.csv")
    assert "_file_modification_time" in res.df.columns


# ------------------------------------------------------------------------------ ingest flow
class FakeConnector:
    def __init__(self, df_factory):
        self.df_factory, self.requests = df_factory, []

    def resolve_database(self):
        return None

    def read_batch(self, request):
        self.requests.append(request)
        df = self.df_factory(request)
        return ReadResult(df=df, source_query="SELECT ...", has_watermark_column=df is not None
                          and "_mdif_watermark" in df.columns)


class FakeRepo:
    def __init__(self, conn):
        self.conn = conn

    def get_connection(self, _):
        return self.conn


@pytest.fixture
def harness(spark, tmp_path, monkeypatch):
    project = ProjectConfig(project_code="demo", catalog="workspace", schema_prefix="demo")
    naming = Naming(project)
    monkeypatch.setattr(Naming, "landing_root", property(lambda self: str(tmp_path / "landing")))
    state = {"watermark": None, "written": [], "schema": None, "fail_times": 0, "landed": []}

    def responder(sql):
        if "vw_watermark_current" in sql and state["watermark"]:
            return [{"watermark_value": state["watermark"]}]
        return []

    executor = RecordingExecutor(responder)
    logger = RunLogger(executor, naming, log=lambda *_: None)

    def fake_write(spark_, df, fq, ds, mode, opts, values, key):
        if state["fail_times"] > 0:
            state["fail_times"] -= 1
            raise RuntimeError("java.net.SocketTimeoutException: Read timed out")
        rows = df.collect()
        state["written"].append({"table": fq, "mode": mode, "rows": rows, "columns": df.columns})
        state["schema"] = df.drop("_mdif_watermark").schema if "_mdif_watermark" in df.columns else df.schema
        return WriteMetrics(str(mode), rows_written=len(rows), table_version=len(state["written"]))

    monkeypatch.setattr(ingest_mod, "write_batch", fake_write)

    def fake_land(spark_, df, fq, execution_id, batch_id):
        # what land_to_table does, without Delta: sanitize, tag, keep, return the slice untagged
        from mdif.engine.audit import sanitize_columns
        clean, renames = sanitize_columns(df)
        rows = clean.collect()
        state["landed"].append({"table": fq, "execution_id": execution_id, "batch_id": batch_id, "rows": rows})
        return LandedSlice(fq, spark_.createDataFrame(rows, clean.schema) if rows else clean.limit(0), len(rows), renames)

    monkeypatch.setattr(ingest_mod, "land_to_table", fake_land)
    monkeypatch.setattr(ingest_mod, "target_schema", lambda spark_, fq: state["schema"])
    conn = ConnectionConfig(project_code="demo", connection_id="erp_sql", connector_type="sqlserver", host="h",
                            secret_keys={"user": "u", "password": "p"})
    return {"spark": spark, "naming": naming, "executor": executor, "logger": logger, "state": state,
            "conn": conn, "monkeypatch": monkeypatch}


def make_ingestor(h, connector, load_mode=LoadMode.INCREMENTAL):
    h["monkeypatch"].setattr(ingest_mod, "get_connector", lambda *a, **k: connector)
    ctx = IngestContext(spark=h["spark"], naming=h["naming"], repo=FakeRepo(h["conn"]), logger=h["logger"],
                        batch_id="batch-1", load_mode=load_mode, run_date="2026-10-05", sleep=lambda s: None,
                        log=lambda *_: None)
    return Ingestor(ctx)


ORDERS = DatasetConfig(project_code="demo", dataset_id="erp_sales_orders", source_system_code="erp",
                       connection_id="erp_sql", source_schema="sales", source_object="sales_orders",
                       load_type="INCREMENTAL", primary_keys=["order_id"], watermark_column="modified_at",
                       max_retries=2, retry_interval_sec=0)


def orders_df(spark, rows):
    return spark.createDataFrame(rows, "order_id INT, amount DOUBLE, modified_at TIMESTAMP").selectExpr(
        "*", "modified_at AS _mdif_watermark")


def test_first_run_full_then_incremental_with_watermark(harness):
    h, spark = harness, harness["spark"]
    batches = [
        [(1, 10.0, datetime(2026, 10, 5, 9, 0)), (2, 20.0, datetime(2026, 10, 5, 9, 30))],
        [(2, 25.0, datetime(2026, 10, 5, 11, 0))],
    ]
    conn = FakeConnector(lambda req: orders_df(spark, batches[len(conn.requests) - 1]))
    ing = make_ingestor(h, conn)

    out1 = ing.run(ORDERS)
    assert out1.status == ExecutionStatus.SUCCEEDED and out1.rows_written == 2
    assert conn.requests[0].effective_load_type == LoadType.FULL
    assert h["state"]["written"][0]["mode"] == WriteMode.OVERWRITE
    assert out1.watermark_to == "2026-10-05 09:30:00"
    assert "_record_hash" in h["state"]["written"][0]["columns"]
    landed = h["state"]["landed"][0]
    assert landed["table"] == "`workspace`.`demo_landing`.`erp_sales_sales_orders`"
    assert landed["execution_id"] == out1.execution_id and len(landed["rows"]) == 2
    final = [q for q in h["executor"].statements if "`execution_log`" in q and "'Succeeded'" in q][0]
    assert "`demo_landing`.`erp_sales_sales_orders`" in final       # landing_path = the landing table

    h["state"]["watermark"] = out1.watermark_to
    out2 = ing.run(ORDERS)
    assert conn.requests[1].effective_load_type == LoadType.INCREMENTAL
    assert conn.requests[1].watermark_from == "2026-10-05 09:30:00"
    assert h["state"]["written"][1]["mode"] == WriteMode.MERGE and out2.watermark_to == "2026-10-05 11:00:00"

    log = [s for s in h["executor"].statements if "`execution_log`" in s and s.startswith("INSERT")]
    assert sum("'Succeeded'" in s for s in log) == 2
    wm = [s for s in h["executor"].statements if "`watermark_history`" in s]
    assert len(wm) == 2 and "'2026-10-05 11:00:00'" in wm[1]


def test_empty_source_is_skipped_without_watermark(harness):
    h, spark = harness, harness["spark"]
    h["state"]["watermark"] = "2026-10-05 09:30:00"
    ing = make_ingestor(h, FakeConnector(lambda req: orders_df(spark, [])))
    out = ing.run(ORDERS)
    assert out.status == ExecutionStatus.SKIPPED and out.rows_read == 0
    assert not h["state"]["written"]
    assert not any("`watermark_history`" in s for s in h["executor"].statements)


def test_transient_error_retries_then_succeeds(harness):
    h, spark = harness, harness["spark"]
    h["state"]["fail_times"] = 1
    ing = make_ingestor(h, FakeConnector(lambda req: orders_df(spark, [(1, 1.0, datetime(2026, 10, 5))])))
    out = ing.run(ORDERS)
    assert out.status == ExecutionStatus.SUCCEEDED and out.attempts == 2
    log = [s for s in h["executor"].statements if "`execution_log`" in s and s.startswith("INSERT")]
    assert sum("'Failed'" in s and "'TIMEOUT'" in s for s in log) == 1


def test_auth_error_fails_without_retry(harness):
    h = harness

    def boom(req):
        raise RuntimeError("com.microsoft.sqlserver.jdbc.SQLServerException: Login failed for user 'x'.")
    out = make_ingestor(h, FakeConnector(boom)).run(ORDERS)
    assert out.status == ExecutionStatus.FAILED and out.attempts == 1 and out.error_category == "AUTH"


def test_schema_drift_is_logged(harness):
    h, spark = harness, harness["spark"]
    h["state"]["schema"] = spark.createDataFrame([], "order_id INT, amount DOUBLE, modified_at TIMESTAMP").schema
    h["state"]["watermark"] = "2026-10-05 08:00:00"
    df = lambda req: spark.createDataFrame(  # noqa: E731
        [(3, 5.0, datetime(2026, 10, 5, 12), "web")], "order_id INT, amount DOUBLE, modified_at TIMESTAMP, channel STRING"
    ).selectExpr("*", "modified_at AS _mdif_watermark")
    out = make_ingestor(h, FakeConnector(df)).run(ORDERS)
    assert out.status == ExecutionStatus.SUCCEEDED
    drift_logs = [s for s in h["executor"].statements if "`schema_change_log`" in s]
    assert len(drift_logs) == 1 and "'added'" in drift_logs[0] and "'channel'" in drift_logs[0]


# ------------------------------------------------------------------------------ uc_table connector
def test_uc_table_watermark_frame(spark):
    from mdif.connectors.uc_table import watermark_frame

    ds = DatasetConfig(project_code="demo", dataset_id="o", source_system_code="erp", connection_id="erp_demo",
                       source_schema="mdif_demo_erp", source_object="sales_orders", load_type="INCREMENTAL",
                       primary_keys=["order_id"], watermark_column="modified_at",
                       watermark_column_secondary="created_at", lookback_minutes=5)
    df = spark.createDataFrame(
        [(1, None, datetime(2026, 10, 5, 9, 0)), (2, datetime(2026, 10, 5, 11, 0), datetime(2026, 10, 1)),
         (3, None, datetime(2026, 10, 5, 9, 58))], "order_id INT, modified_at TIMESTAMP, created_at TIMESTAMP")
    full, has = watermark_frame(df, ds, LoadType.FULL, None, None, None)
    assert has and full.count() == 3 and "_mdif_watermark" in full.columns
    inc, _ = watermark_frame(df, ds, LoadType.INCREMENTAL, "2026-10-05 10:00:00", None, None)
    assert sorted(r["order_id"] for r in inc.collect()) == [2, 3]          # 3 is inside the 5-minute look-back
    rel, _ = watermark_frame(df, ds, LoadType.INCREMENTAL, None, "2026-10-05", "2026-10-05 10:00:00")
    assert sorted(r["order_id"] for r in rel.collect()) == [1, 3]


def test_uc_table_connector_reads_a_table(spark):
    from mdif.config.models import ConnectionConfig
    from mdif.connectors.base import ReadRequest, get_connector

    import shutil
    import uuid

    schema = f"mdif_uc_test_{uuid.uuid4().hex[:8]}"
    spark.sql(f"CREATE SCHEMA {schema}")
    spark.createDataFrame([(1, datetime(2026, 10, 5, 9)), (2, datetime(2026, 10, 5, 12))],
                          "id INT, modified_at TIMESTAMP").write.saveAsTable(f"{schema}.t")
    conn = ConnectionConfig(project_code="demo", connection_id="uc", connector_type="uc_table",
                            database="spark_catalog")
    assert conn.auth_type.value == "none"
    c = get_connector(conn, spark, secrets=lambda s, k: "")
    ds = DatasetConfig(project_code="demo", dataset_id="t", source_system_code="x", connection_id="uc",
                       source_schema=schema, source_object="t", load_type="INCREMENTAL",
                       watermark_column="modified_at", primary_keys=["id"])
    res = c.read_batch(ReadRequest(ds, LoadType.INCREMENTAL, watermark_from="2026-10-05 10:00:00"))
    assert [r["id"] for r in res.df.collect()] == [2] and res.has_watermark_column
    q = DatasetConfig(project_code="demo", dataset_id="q", source_system_code="x", connection_id="uc",
                      source_query=f"SELECT id * 10 AS id FROM ${{catalog}}.{schema}.t", source_object="q")
    assert sorted(r["id"] for r in c.read_batch(ReadRequest(q, LoadType.FULL)).df.collect()) == [10, 20]
    location = spark.sql(f"DESCRIBE SCHEMA EXTENDED {schema}").where("info_name = 'Location'").first()["info_value"]
    spark.sql(f"DROP SCHEMA {schema} CASCADE")
    shutil.rmtree(location.replace("file:", ""), ignore_errors=True)
