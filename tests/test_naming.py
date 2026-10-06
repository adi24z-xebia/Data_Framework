from mdif.config.models import DatasetConfig, ProjectConfig
from mdif.config.naming import Naming


def test_schema_prefix_and_paths(naming):
    assert naming.schema("meta") == "demo_meta" and naming.schema("logs") == "demo_logs"
    assert naming.fq_table("bronze", "x") == "`workspace`.`demo_bronze`.`x`"
    assert naming.landing_root == "/Volumes/workspace/demo_landing/raw"
    ds = DatasetConfig(project_code="demo", dataset_id="o", source_system_code="erp", connection_id="c",
                       source_schema="sales", source_object="orders")
    assert naming.landing_slice_path(ds, "2026-10-05", "abc") == \
        "/Volumes/workspace/demo_landing/raw/erp/sales_orders/2026/10/05/abc"
    assert naming.quarantine_table(ds) == "`workspace`.`demo_quarantine`.`erp_sales_orders_quarantine`"
    assert naming.checkpoint_path(ds, "bronze") == "/Volumes/workspace/demo_meta/checkpoints/o/bronze"
    assert naming.landing_table(ds) == "`workspace`.`demo_landing`.`erp_sales_orders`"
    assert naming.dqx_checks_table == "workspace.demo_dq.dqx_checks"
    assert naming.framework_volume == "/Volumes/workspace/demo_meta/framework"


def test_no_prefix_uses_plain_layers():
    n = Naming(ProjectConfig(project_code="sales", env="prod"))
    assert n.catalog == "sales_prod"
    assert n.fq_schema("silver") == "`sales_prod`.`silver`"
    assert n.template_vars()["dq"] == "`sales_prod`.`dq`"
