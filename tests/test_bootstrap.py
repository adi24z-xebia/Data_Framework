import pytest

from mdif.bootstrap import bootstrap
from mdif.config.models import ProjectConfig
from mdif.metadata.executor import RecordingExecutor
from tests.test_repository import responder_for


def test_bootstrap_order_and_objects(naming, project):
    base = responder_for(naming)

    def responder(sql):
        if sql.startswith("SHOW CATALOGS"):
            return [{"catalog": "workspace"}]
        return base(sql)

    x = RecordingExecutor(responder)
    report = bootstrap(x, project, log=lambda *_: None)
    stmts = x.statements
    first_schema = next(i for i, s in enumerate(stmts) if s.startswith("CREATE SCHEMA"))
    first_volume = next(i for i, s in enumerate(stmts) if s.startswith("CREATE VOLUME"))
    first_table = next(i for i, s in enumerate(stmts) if s.startswith("CREATE TABLE IF NOT EXISTS `workspace`.`demo_meta`.project"))
    assert first_schema < first_volume < first_table
    assert sum(s.startswith("CREATE SCHEMA") for s in stmts) == 7
    assert report.volumes == ["/Volumes/workspace/demo_meta/framework", "/Volumes/workspace/demo_meta/checkpoints",
                              "/Volumes/workspace/demo_landing/raw"]
    assert any("`demo_dq`.dqx_checks" in s for s in stmts)
    assert report.custom_checks >= 10 and any("`custom_check`" in s and s.startswith("MERGE") for s in stmts)
    assert "dqx_checks" in report.verified["demo_dq"] and "dataset" in report.verified["demo_meta"]
    assert report.migrations.applied == [1, 2, 3, 4, 5]
    assert report.rules.inserted >= 20
    assert any(s.startswith("MERGE INTO `workspace`.`demo_dq`.`rule_definition`") for s in stmts)


def test_bootstrap_refuses_missing_catalog_without_create(project):
    x = RecordingExecutor(lambda sql: [])
    with pytest.raises(RuntimeError, match="does not exist"):
        bootstrap(x, project, log=lambda *_: None)


def test_bootstrap_creates_catalog_when_allowed():
    p = ProjectConfig(project_code="sales", create_catalog=True)
    x = RecordingExecutor(lambda sql: [])
    with pytest.raises(KeyError):  # stops at the first DESCRIBE (empty responder), after creating the catalog
        bootstrap(x, p, log=lambda *_: None)
    assert x.statements[0] == "CREATE CATALOG IF NOT EXISTS `sales_dev`"


def test_verify_names_missing_objects(naming):
    from mdif.bootstrap import verify

    def responder(sql):
        if "information_schema.tables" in sql:
            return [{"table_schema": "demo_meta", "table_name": "dataset"}]
        return []
    with pytest.raises(RuntimeError) as err:
        verify(RecordingExecutor(responder), naming)
    msg = str(err.value)
    assert "demo_dq.dqx_checks" in msg and "demo_dq.rule_mapping" in msg and "demo_landing.raw (volume)" in msg
    assert "demo_meta.dataset," not in msg
