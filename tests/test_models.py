from pathlib import Path

import pytest
from pydantic import ValidationError

from mdif.config.enums import DQMode, LandingFormat, LoadType, WatermarkType, WriteMode
from mdif.config.models import ConnectionConfig, DatasetConfig, ProjectBundle, ProjectConfig, to_slug
from mdif.metadata.repository import load_bundle_yaml


def ds(**kw):
    base = dict(project_code="demo", dataset_id="d1", source_system_code="erp", connection_id="c1",
                source_schema="sales", source_object="orders")
    base.update(kw)
    return DatasetConfig(**base)


def test_defaults_derive_write_mode_landing_and_target():
    full = ds()
    assert full.write_mode == WriteMode.OVERWRITE
    assert full.landing_format == LandingFormat.DELTA
    assert full.target_table == "erp_sales_orders"

    inc = ds(load_type=LoadType.INCREMENTAL, watermark_column="modified_at", primary_keys=["id"])
    assert inc.write_mode == WriteMode.MERGE
    assert inc.watermark_type == WatermarkType.TIMESTAMP

    stream = ds(load_type=LoadType.STREAM, source_schema=None, source_object="order-events")
    assert stream.write_mode == WriteMode.APPEND
    assert stream.landing_format == LandingFormat.DELTA
    assert stream.target_table == "erp_order_events"


@pytest.mark.parametrize("kw,msg", [
    (dict(load_type="INCREMENTAL"), "watermark_column"),
    (dict(write_mode="merge"), "primary_keys"),
    (dict(load_type="STREAM", write_mode="merge", primary_keys=["id"]), "append"),
    (dict(num_partitions=4), "partition_column"),
    (dict(dataset_id="Bad-Id"), "dataset_id"),
])
def test_dataset_rules(kw, msg):
    with pytest.raises(ValidationError, match=msg):
        ds(**kw)


def test_connection_rules_and_default_ports():
    c = ConnectionConfig(project_code="demo", connection_id="erp", connector_type="sqlserver", host="h",
                         secret_keys={"user": "u", "password": "p"})
    assert c.port == 1433
    with pytest.raises(ValidationError, match="secret_keys"):
        ConnectionConfig(project_code="demo", connection_id="erp", connector_type="sqlserver", host="h")
    with pytest.raises(ValidationError, match="servicebus"):
        ConnectionConfig(project_code="demo", connection_id="eh", connector_type="eventhubs", host="x.example.com",
                         auth_type="connection_string", secret_keys={"connection_string": "k"})
    eh = ConnectionConfig(project_code="demo", connection_id="eh", connector_type="eventhubs",
                          host="ns.servicebus.windows.net", auth_type="connection_string",
                          secret_keys={"connection_string": "k"})
    assert eh.port == 9093
    with pytest.raises(ValidationError, match="uc_connection"):
        ConnectionConfig(project_code="demo", connection_id="ora", connector_type="oracle_jdbc", host="h",
                         secret_keys={"user": "u", "password": "p"})


def test_project_defaults():
    p = ProjectConfig(project_code="sales")
    assert p.resolved_catalog == "sales_dev"
    assert p.resolved_secret_scope == "mdif_sales"
    with pytest.raises(ValidationError):
        ProjectConfig(project_code="9bad")


def test_effective_dq_mode():
    p = ProjectConfig(project_code="demo", default_dq_mode="flag")
    assert ds().effective_dq_mode(p) == DQMode.FLAG
    assert ds(dq_mode="quarantine").effective_dq_mode(p) == DQMode.QUARANTINE
    assert ds(dq_enabled=False).effective_dq_mode(p) == DQMode.OFF


def test_to_slug():
    assert to_slug("dbo.[Order Lines]") == "dbo_order_lines"
    assert to_slug("123abc") == "t_123abc"


def test_demo_bundle_is_valid(demo_yaml):
    b = load_bundle_yaml(demo_yaml)
    assert b.project.project_code == "demo"
    assert {d.dataset_id for d in b.datasets} >= {"erp_sales_orders", "order_events", "partner_prices"}
    orders = next(d for d in b.datasets if d.dataset_id == "erp_sales_orders")
    assert orders.write_mode == WriteMode.MERGE


def test_bundle_cross_reference_errors(demo_yaml):
    import yaml
    data = yaml.safe_load(demo_yaml)
    data["datasets"][0]["connection_id"] = "missing"
    data["datasets"][1]["source_system_code"] = "nope"
    stream = next(d for d in data["datasets"] if d["dataset_id"] == "order_events")
    stream["load_type"] = "FULL"
    stream.pop("connector_options")
    with pytest.raises(ValidationError) as err:
        ProjectBundle(**data)
    text = str(err.value)
    assert "unknown connection_id 'missing'" in text
    assert "unknown source_system_code 'nope'" in text
    assert "does not fit eventhubs" in text


def test_store_demo_files_have_1000_plus_rows_per_day1_file():
    from mdif.demo import demo_files, demo_folder

    b = load_bundle_yaml((Path(__file__).resolve().parents[1] / "demo" / "project.yaml").read_text())
    store = {d.dataset_id: d for d in b.datasets if d.source_system_code == "store"}
    assert set(store) == {"store_customers", "store_products", "store_orders"}
    for ds in store.values():
        assert demo_folder(ds) == ds.dataset_id and str(ds.write_mode) == "merge"
        files = demo_files(demo_folder(ds))
        assert len(files) == 2 and files[0][1].count(b"\n") - 1 >= 1000
    assert {r.dataset_id for r in b.dq_rules} >= set(store)
    assert demo_folder(next(d for d in b.datasets if d.dataset_id == "partner_prices")) == "partner_prices"
