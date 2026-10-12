import json

import pytest

from mdif.config.enums import ConnectorType
from mdif.config.models import ProjectConfig
from mdif.metadata.executor import RecordingExecutor
from mdif_app.deployer import bundle_from_project, bundle_from_yaml_text, deploy, deploy_paths
from mdif_app.forms import FORMS, build_connection
from mdif_app.ops import OpsError, run_operation
from mdif_app.release import find_release
from mdif_app.store import Store
from mdif_app.workspace import normalize_host
from tests.app.fakes import FakeW
from tests.test_repository import responder_for

ROOT = __import__("pathlib").Path(__file__).resolve().parents[2]


@pytest.fixture
def release(tmp_path):
    import mdif
    (tmp_path / "dist").mkdir()
    (tmp_path / "dist" / f"mdif-{mdif.__version__}-py3-none-any.whl").write_bytes(b"WHEEL")
    (tmp_path / "notebooks").mkdir()
    for nb in ("00_bootstrap", "20_batch_start", "21_process_dataset", "22_batch_finalize", "40_connection_ops"):
        (tmp_path / "notebooks" / f"{nb}.py").write_text("# Databricks notebook source\n")
    (tmp_path / "notebooks" / "helper.py").write_text("not a notebook")
    return find_release(tmp_path)


def test_release_detection(release, tmp_path):
    assert release.wheel.name.startswith("mdif-") and len(release.notebooks) == 5 and not release.problems
    assert find_release(tmp_path / "nothing").problems


def test_normalize_host():
    assert normalize_host("dbc-1.cloud.databricks.com/?o=123#workspace") == "https://dbc-1.cloud.databricks.com"
    with pytest.raises(ValueError):
        normalize_host("  ")


def test_deploy_end_to_end_with_fakes(release, naming):
    bundle = bundle_from_yaml_text((ROOT / "demo" / "project.yaml").read_text())
    base = responder_for(naming)

    def responder(sql):
        if sql.startswith("SHOW CATALOGS"):
            return [{"catalog": "workspace"}]
        if "FROM `workspace`.`demo_meta`.`load_group`" in sql and "AS _k" not in sql:
            return [{"project_code": "demo", "load_group_code": g.load_group_code, "cron": g.cron,
                     "timezone": "UTC", "max_concurrency": "4", "stop_on_error": "false", "is_active": "true"}
                    for g in bundle.load_groups]
        return base(sql)

    w, x = FakeW(), RecordingExecutor(responder)
    steps = list(deploy(w, x, release, bundle))
    assert [s.key for s in steps] == ["folder", "notebooks", "bootstrap", "upload", "config", "demo", "secrets", "jobs"]
    demo = next(s for s in steps if s.key == "demo")
    assert "partner_prices: dropped prices_2026-10-01.csv" in demo.detail
    assert any("CREATE TABLE IF NOT EXISTS `workspace`.`mdif_demo_erp`.sales_orders" in q for q in x.statements)
    incoming = "/Volumes/workspace/demo_landing/raw/partner/prices/incoming"
    assert f"{incoming}/prices_2026-10-01.csv" in w.uploaded
    for obj, name in (("customers", "customers_2026-10-01.csv"), ("products", "products_2026-10-01.csv"),
                      ("orders", "orders_2026-10-01.csv")):
        assert f"store_{obj}: dropped {name}" in demo.detail
        assert f"/Volumes/workspace/demo_landing/raw/store/{obj}/incoming/{name}" in w.uploaded
    assert "Run now > files_daily / store_daily" in demo.detail
    assert all(s.ok for s in steps)
    paths = deploy_paths(bundle.project, release)
    assert w.imported == [f"{paths.folder}/{n}" for n in
                          ("00_bootstrap", "20_batch_start", "21_process_dataset", "22_batch_finalize", "40_connection_ops")]
    assert w.uploaded[paths.wheel] == b"WHEEL" and b"project_code: demo" in w.uploaded[paths.project_yaml]
    assert "mdif_demo" in w.scopes
    assert set(w.jobs_by_name) == {"mdif_demo_batch_erp_hourly", "mdif_demo_batch_streams",
                                   "mdif_demo_batch_files_daily", "mdif_demo_batch_store_daily",
                                   "mdif_demo_connection_ops", "mdif_demo_adhoc"}
    # second deploy: jobs are reset, not duplicated, and the demo file is not dropped again
    steps2 = list(deploy(w, x, release, bundle))
    assert len(w.jobs_by_name) == 6
    assert "files already present" in next(s for s in steps2 if s.key == "demo").detail
    # run_demo starts the demo load groups' jobs
    steps3 = list(deploy(w, x, release, bundle, run_demo=True))
    runs = next(s for s in steps3 if s.key == "demo_runs")
    assert runs.ok and {r["load_group"] for r in runs.data["runs"]} == {"files_daily", "store_daily"}
    assert any(c[1].endswith("/jobs/reset") for c in w.api_client.calls)


def test_deploy_stops_on_incomplete_release(tmp_path):
    steps = list(deploy(FakeW(), RecordingExecutor(), find_release(tmp_path),
                        bundle_from_project(ProjectConfig(project_code="xx"))))
    assert len(steps) == 1 and not steps[0].ok


def test_bundle_from_project_renames_children(demo_yaml):
    b = bundle_from_yaml_text(demo_yaml)
    renamed = bundle_from_project(ProjectConfig(project_code="retail", catalog="workspace", schema_prefix="retail"), b)
    assert renamed.project.project_code == "retail"
    assert {d.project_code for d in renamed.datasets} == {"retail"} and len(renamed.dq_rules) == len(b.dq_rules)


def test_ops_polls_and_downloads(project):
    w = FakeW(ops_result={"ok": True, "message": "2 object(s)", "output_path": "/Volumes/x/ops/r.json"},
              files={"/Volumes/x/ops/r.json": json.dumps([{"schema": "sales", "name": "orders"}]).encode()})
    w.jobs_by_name["mdif_demo_connection_ops"] = 9
    seen = []
    out = run_operation(w, project, "discover", "erp_sql", pattern="sales%", on_status=seen.append,
                        sleep=lambda s: None)
    assert out["data"][0]["name"] == "orders" and out["run_url"].endswith("/jobs/9/runs/555")
    assert w.last_run_params["operation"] == "discover" and w.last_run_params["pattern"] == "sales%"
    assert seen[0] == "running" and seen[-1] == "terminated (success)"


def test_ops_needs_deploy(project):
    with pytest.raises(OpsError, match="Deploy"):
        run_operation(FakeW(), project, "test", "x", sleep=lambda s: None)


def test_build_connection_from_form():
    c = build_connection("demo", "erp_sql", ConnectorType.SQLSERVER,
                         {"host": "srv.database.windows.net", "port": None, "database": "erp"},
                         {"encrypt": True, "loginTimeout": 30})
    assert c.port == 1433 and c.secret_keys == {"user": "erp_sql_user", "password": "erp_sql_password"}
    assert c.options == {"encrypt": True, "loginTimeout": 30}
    f = build_connection("demo", "drops", ConnectorType.FILES, {}, {})
    assert f.auth_type.value == "none" and f.secret_keys == {}
    assert all(t in FORMS for t in (ConnectorType.SQLSERVER, ConnectorType.POSTGRESQL, ConnectorType.FILES))


def test_store_layer_counts(project):
    def responder(sql):
        if "information_schema.tables" in sql:
            return [{"table_schema": "demo_landing", "table_name": "erp_sales_customers"},
                    {"table_schema": "demo_bronze", "table_name": "erp_sales_customers"},
                    {"table_schema": "demo_silver", "table_name": "erp_sales_customers"}]
        if "UNION ALL" in sql or "count(*) AS n" in sql:
            return [{"dataset_id": "erp_customers", "layer": "landing", "n": "9"},
                    {"dataset_id": "erp_customers", "layer": "bronze", "n": "8"},
                    {"dataset_id": "erp_customers", "layer": "silver", "n": "6"}]
        if "`dataset`" in sql:
            return [{"project_code": "demo", "dataset_id": "erp_customers", "source_system_code": "erp",
                     "connection_id": "erp_sql", "source_schema": "sales", "source_object": "customers",
                     "load_type": "FULL", "target_table": "erp_sales_customers"},
                    {"project_code": "demo", "dataset_id": "partner_prices", "source_system_code": "partner",
                     "connection_id": "f", "source_object": "prices", "load_type": "FULL",
                     "target_table": "partner_prices"}]
        return []
    df = Store(RecordingExecutor(responder), project).layer_counts()
    rows = {r["dataset_id"]: r for r in df.to_dict("records")}
    assert rows["erp_customers"]["landing"] == 9 and rows["erp_customers"]["bronze"] == 8
    assert rows["erp_customers"]["silver"] == 6
    assert rows["erp_customers"]["quarantine"] == 0 and rows["partner_prices"]["bronze"] == 0


def test_drop_next_demo_file_sequence():
    from mdif_app.deployer import drop_next_demo_file
    w, inc = FakeW(), "/Volumes/c/s_landing/raw/partner/prices/incoming"
    assert drop_next_demo_file(w, inc) == "prices_2026-10-01.csv"
    assert drop_next_demo_file(w, inc) == "prices_2026-10-02.csv"
    assert drop_next_demo_file(w, inc) is None
    assert b"currency" in w.uploaded[f"{inc}/prices_2026-10-02.csv"]


def test_drop_next_demo_file_per_folder():
    from mdif_app.deployer import drop_next_demo_file
    w, inc = FakeW(), "/Volumes/c/s_landing/raw/store/orders/incoming"
    assert drop_next_demo_file(w, inc, folder="store_orders") == "orders_2026-10-01.csv"
    assert drop_next_demo_file(w, inc, folder="store_orders") == "orders_2026-10-02.csv"
    assert drop_next_demo_file(w, inc, folder="store_orders") is None
    assert b"coupon_code" in w.uploaded[f"{inc}/orders_2026-10-02.csv"]
