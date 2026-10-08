import re

from mdif.config.models import DatasetConfig
from mdif.metadata.executor import RecordingExecutor
from mdif.metadata.migrator import load_migrations
from mdif.metadata.repository import SPECS, MetadataRepository, dump_bundle_yaml, load_bundle_yaml


def ddl_types(naming):
    """DESCRIBE TABLE answers, built from the real migration DDL."""
    types = {}
    for m in load_migrations():
        for stmt in m.statements(naming):
            mt = re.match(r"CREATE TABLE IF NOT EXISTS (`[^`]+`\.`[^`]+`\.)(\w+) \((.*)\) USING DELTA", stmt, re.S)
            if mt:
                cols = []
                for line in mt.group(3).splitlines():
                    parts = line.strip().rstrip(",").split()
                    if parts:
                        cols.append({"col_name": parts[0].strip("`"), "data_type": parts[1]})
                types[mt.group(1) + f"`{mt.group(2)}`"] = cols
            ma = re.match(r"ALTER TABLE (`[^`]+`\.`[^`]+`\.)(\w+) ADD COLUMNS \((.*)\)\s*$", stmt.strip(), re.S)
            if ma:
                for line in ma.group(3).splitlines():
                    parts = line.strip().rstrip(",").split()
                    if parts:
                        types[ma.group(1) + f"`{ma.group(2)}`"].append({"col_name": parts[0], "data_type": parts[1]})
    return types


def responder_for(naming, existing=None):
    from mdif.bootstrap import expected_objects
    from mdif.config.naming import VOLUMES

    types = ddl_types(naming)

    def responder(sql):
        if "information_schema.tables" in sql:      # bootstrap verification: everything exists
            return [{"table_schema": sch, "table_name": t} for sch, names in expected_objects(naming).items()
                    for t in names]
        if "information_schema.volumes" in sql:
            return [{"volume_schema": naming.schema(layer), "volume_name": v} for layer, v, _ in VOLUMES]
        if sql.startswith("DESCRIBE TABLE "):
            return types[sql[len("DESCRIBE TABLE "):]]
        if "AS _k" in sql:
            return existing or []
        return []
    return responder


def test_import_bundle_merges_and_audits(naming, demo_yaml):
    bundle = load_bundle_yaml(demo_yaml)
    x = RecordingExecutor(responder_for(naming))
    repo = MetadataRepository(x, naming, framework_version="0.1.0")
    results = repo.import_bundle(bundle)
    assert results["dataset"].inserted == len(bundle.datasets)
    merge = next(s for s in x.statements if s.startswith("MERGE INTO `workspace`.`demo_meta`.`dataset`"))
    assert "CAST(array('order_id') AS ARRAY<STRING>)" in merge
    assert "t.`config_version` = coalesce(t.`config_version`, 0) + 1" in merge
    assert "ON t.`project_code` = s.`project_code` AND t.`dataset_id` = s.`dataset_id`" in merge
    audits = [s for s in x.statements if "config_audit" in s]
    assert audits and "'yaml'" in audits[0]


def test_unchanged_rows_are_not_rewritten(naming):
    ds = DatasetConfig(project_code="demo", dataset_id="d1", source_system_code="erp", connection_id="c",
                       source_object="t", primary_keys=["id"], connector_options={"a": 1})
    repo0 = MetadataRepository(RecordingExecutor(responder_for(naming)), naming)
    row = repo0._to_row(ds, repo0.column_types(SPECS["dataset"]))
    # warehouse-style answer: everything as text
    stored = {k: (None if v is None else (str(v).lower() if isinstance(v, bool) else
                  ('["id"]' if k == "primary_keys" else ('[]' if isinstance(v, list) else str(v)))))
              for k, v in row.items()}
    stored["_k"] = "demo|d1"
    x = RecordingExecutor(responder_for(naming, existing=[stored]))
    res = MetadataRepository(x, naming).upsert("dataset", [ds])
    assert (res.inserted, res.updated, res.unchanged) == (0, 0, 1)
    assert not any(s.startswith("MERGE") for s in x.statements)


def test_from_row_parses_json_and_text_arrays():
    row = {"project_code": "demo", "dataset_id": "d1", "source_system_code": "erp", "connection_id": "c",
           "source_object": "t", "load_type": "FULL", "primary_keys": '["id"]', "connector_options": '{"a": 1}',
           "force_full_load": "false", "max_retries": "3", "created_at": "ignored"}
    ds = MetadataRepository._from_row(DatasetConfig, row)
    assert ds.primary_keys == ["id"] and ds.connector_options == {"a": 1} and ds.max_retries == 3


def test_yaml_round_trip(demo_yaml):
    bundle = load_bundle_yaml(demo_yaml)
    again = load_bundle_yaml(dump_bundle_yaml(bundle))
    assert again == bundle
