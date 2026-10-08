"""DQ tests: real DQX 0.15 on local Spark; Delta writes are captured instead of executed."""

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("databricks.labs.dqx")
from unittest.mock import MagicMock  # noqa: E402

from databricks.labs.dqx.engine import DQEngine  # noqa: E402
from databricks.sdk import WorkspaceClient  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from mdif.config.enums import WriteMode  # noqa: E402
from mdif.config.models import DatasetConfig, ProjectConfig  # noqa: E402
from mdif.config.naming import Naming  # noqa: E402
from mdif.dq import runner as runner_mod  # noqa: E402
from mdif.dq.check_builder import build_checks  # noqa: E402
from mdif.dq.models import RuleMapping, load_rule_seed  # noqa: E402
from mdif.dq.runner import DQRunner  # noqa: E402
from mdif.engine.audit import add_audit_columns  # noqa: E402
from mdif.logging.run_logger import RunLogger  # noqa: E402
from mdif.metadata.executor import RecordingExecutor  # noqa: E402

DEFS = {d.rule_code: d for d in load_rule_seed()}


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def rule(check, code, **kw):
    return RuleMapping(project_code="demo", dataset_id="partner_prices", check_name=check, rule_code=code, **kw)


RULES = [
    rule("sku_present", "not_null_not_empty", column_name="sku"),
    rule("price_non_negative", "non_negative_number", column_name="price"),
    rule("currency_known", "accepted_values", column_name="currency", allowed_values=["AED", "USD"],
         criticality="warn"),
    rule("sku_unique", "uniqueness_key", check_columns=["sku"]),
    rule("bogus", "no_such_rule", column_name="sku"),
]


def test_build_checks_skips_missing_columns_and_unknown_rules():
    cs = build_checks(RULES, DEFS, ["sku", "price", "valid_from"], lambda t: t,
                      custom_functions={"is_non_negative_number"})
    assert [b.check["name"] for b in cs.built] == ["sku_present", "price_non_negative", "sku_unique"]
    reasons = {s.check_name: s.reason for s in cs.skipped}
    assert "missing column" in reasons["currency_known"] and "unknown rule_code" in reasons["bogus"]
    nn = cs.by_name()["price_non_negative"].check
    assert nn["check"] == {"function": "is_non_negative_number", "arguments": {"column": "price"}}
    assert nn["user_metadata"]["dq_dimension"] == "Validity"


def test_build_checks_argument_errors_become_skips():
    cs = build_checks([rule("r", "in_range", column_name="price")], DEFS, ["price"], lambda t: t)
    assert not cs.built and "min_value" in cs.skipped[0].reason


class FakeRepo:
    def __init__(self, mappings, columns=None):
        self.mappings = mappings
        self.columns = columns or []

    def list(self, kind, where=None, active_only=False):
        if kind == "dataset_column":
            return self.columns
        return list(DEFS.values()) if kind == "rule_definition" else self.mappings


@pytest.fixture
def make_runner(spark, monkeypatch):
    def factory(df, mode, threshold=None, policy="fail_open", pks=None, columns=None, **ds_kw):
        project = ProjectConfig(project_code="demo", catalog="workspace", schema_prefix="demo")
        naming = Naming(project)
        x = RecordingExecutor()
        logger = RunLogger(x, naming, log=lambda *_: None)
        writes = []

        def fake_write(spark_, out_df, fq, ds, wm, opts=None, rv=None, rk=None, merge_only_changed=True, keys=None):
            writes.append({"table": fq, "mode": wm, "rows": out_df.collect(), "columns": out_df.columns,
                           "keys": keys})

        def fake_scd2(spark_, out_df, fq, ds, keys, track=None):
            writes.append({"table": fq, "mode": "scd2", "rows": out_df.collect(), "columns": out_df.columns,
                           "keys": keys, "track": track})

        deletes, closes = [], []
        monkeypatch.setattr(runner_mod, "write_batch", fake_write)
        monkeypatch.setattr(runner_mod, "scd2_merge", fake_scd2)
        monkeypatch.setattr(runner_mod, "delete_keys", lambda s, fq, kdf, keys: deletes.append(kdf.count()))
        monkeypatch.setattr(runner_mod, "close_current",
                            lambda s, fq, kdf, keys: closes.append((keys, sorted(r[keys[0]] for r in kdf.collect()))))
        r = DQRunner(spark, naming, FakeRepo(RULES, columns), logger,
                     engine_factory=lambda s: DQEngine(MagicMock(spec=WorkspaceClient), spark=s), log=lambda *_: None)
        appended = []
        r.read_bronze = lambda bronze, eid: df
        r.table_exists = lambda fq: True

        def table_round_trip(engine, ds, checks):
            # what TableChecksStorageConfig does: checks -> DQX table rows -> checks
            from databricks.labs.dqx.checks_storage import DataFrameConverter
            rows = DataFrameConverter.to_dataframe(spark, checks, run_config_name=ds.dataset_id)
            synced.append(rows.collect())
            return DataFrameConverter.from_dataframe(rows, run_config_name=ds.dataset_id)

        synced = []
        r.sync_checks = table_round_trip
        r.append_table = lambda fq, d: appended.append((fq, d.collect()))
        ds = DatasetConfig(project_code="demo", dataset_id="partner_prices", source_system_code="partner",
                           connection_id="partner_files", source_object="prices", load_type="FULL",
                           dq_mode=mode, dq_error_threshold_pct=threshold, dq_failure_policy=policy,
                           primary_keys=pks or [], **ds_kw)
        return r, ds, {"writes": writes, "appended": appended, "deletes": deletes, "closes": closes, "executor": x,
                       "synced": synced}
    return factory


def bronze_df(spark):
    raw = spark.createDataFrame(
        [("SKU-100", "43.50", "AED"), ("SKU-101", "38.00", "EUR"), ("", "12.00", "USD"),
         ("SKU-301", "-4.00", "AED"), ("SKU-100", "44.00", "AED")],
        "sku STRING, price STRING, currency STRING")
    return add_audit_columns(raw, batch_id="b", execution_id="e1", load_type="FULL", source_system_code="partner",
                             source_object="prices", source_database=None)


def test_quarantine_mode_end_to_end(spark, make_runner):
    r, ds, cap = make_runner(bronze_df(spark), "quarantine")
    out = r.run(ds, "b", "e1", WriteMode.OVERWRITE)
    # errors: '' sku (row 3), -4 price (row 4), SKU-100 duplicated (rows 1 and 5); warn: EUR (row 2)
    assert (out.input_rows, out.error_rows, out.warning_rows, out.valid_rows) == (5, 4, 1, 1)
    assert out.status == "Succeeded" and out.checks_applied == 4 and [s.check_name for s in out.skipped] == ["bogus"]
    silver = next(w for w in cap["writes"] if "demo_silver" in w["table"])
    quarantine = next(w for w in cap["writes"] if "demo_quarantine" in w["table"])
    assert [row["sku"] for row in silver["rows"]] == ["SKU-101"]           # warn-only row is valid ...
    assert len(quarantine["rows"]) == 5                                     # ... and also quarantined (DQX)
    assert "_errors" not in silver["columns"] and "_warnings" in silver["columns"]
    assert "_quarantined_at" in quarantine["columns"]
    per = {c["check_name"]: c for c in out.per_check}
    assert per["sku_unique"]["error_rows"] == 2 and per["currency_known"]["warning_rows"] == 1
    sql = cap["executor"].statements
    assert any("`check_result`" in s for s in sql) and any("`dq_run_log`" in s and "'Succeeded'" in s for s in sql)
    assert any("'Succeeded'" in s and "'dq'" in s for s in sql if "`execution_log`" in s)
    dqx_rows = cap["synced"][0]
    assert {r["run_config_name"] for r in dqx_rows} == {"partner_prices"} and len(dqx_rows) == 4
    assert dqx_rows[0]["check"]["function"] == "is_not_null_and_not_empty"
    samples = cap["appended"][0][1]
    assert {s["check_name"] for s in samples} == {"sku_present", "price_non_negative", "sku_unique", "currency_known"}


def test_flag_mode_keeps_all_rows_with_flags(spark, make_runner):
    r, ds, cap = make_runner(bronze_df(spark), "flag")
    out = r.run(ds, "b", "e1", WriteMode.OVERWRITE)
    silver = cap["writes"][0]
    assert len(silver["rows"]) == 5 and "_dq_has_errors" in silver["columns"]
    assert sum(1 for row in silver["rows"] if row["_dq_has_errors"]) == 4
    assert not any("demo_quarantine" in w["table"] for w in cap["writes"]) and out.status == "Succeeded"


def test_threshold_fail_closed_blocks_silver(spark, make_runner):
    r, ds, cap = make_runner(bronze_df(spark), "quarantine", threshold=50, policy="fail_closed")
    out = r.run(ds, "b", "e1", WriteMode.OVERWRITE)
    assert out.status == "Failed_DQ" and out.error_pct == 80.0
    assert not any("demo_silver" in w["table"] for w in cap["writes"])
    assert any("demo_quarantine" in w["table"] for w in cap["writes"])
    assert any("'Failed_DQ'" in s and "'DATA_QUALITY'" in s for s in cap["executor"].statements if "`execution_log`" in s)


def test_merge_quarantine_removes_failing_keys(spark, make_runner):
    r, ds, cap = make_runner(bronze_df(spark), "quarantine", pks=["sku"])
    r.run(ds, "b", "e1", WriteMode.MERGE)
    assert cap["deletes"] == [4]


def test_silver_scd2_closes_failing_keys_instead_of_deleting(spark, make_runner):
    r, ds, cap = make_runner(bronze_df(spark), "quarantine", pks=["sku"], silver_load_type="scd2",
                             scd2_track_columns=["price"])
    r.run(ds, "b", "e1", WriteMode.MERGE)
    silver = next(w for w in cap["writes"] if "demo_silver" in w["table"])
    assert silver["mode"] == "scd2" and silver["keys"] == ["sku"] and silver["track"] == ["price"]
    assert cap["deletes"] == [] and cap["closes"] == [(["sku"], ["", "SKU-100", "SKU-100", "SKU-301"])]


def test_silver_load_type_overrides_bronze_write_mode(spark, make_runner):
    r, ds, cap = make_runner(bronze_df(spark), "off", pks=["sku"], silver_load_type="append")
    r.run(ds, "b", "e1", WriteMode.MERGE)
    assert cap["writes"][0]["mode"] == WriteMode.APPEND
    r2, ds2, cap2 = make_runner(bronze_df(spark), "off", pks=["sku"], silver_load_type="scd1",
                                silver_keys=["sku", "currency"])
    r2.run(ds2, "b", "e1", WriteMode.OVERWRITE)
    assert cap2["writes"][0]["mode"] == WriteMode.MERGE and cap2["writes"][0]["keys"] == ["sku", "currency"]


def test_dataset_columns_shape_rows_before_dq(spark, make_runner):
    from mdif.config.models import DatasetColumn

    cols = [DatasetColumn(project_code="demo", dataset_id="partner_prices", source_column="sku",
                          target_column="product_sku"),
            DatasetColumn(project_code="demo", dataset_id="partner_prices", source_column="price",
                          cast_type="decimal(10,2)"),
            DatasetColumn(project_code="demo", dataset_id="partner_prices", source_column="currency",
                          mask_rule="redact")]
    r, ds, cap = make_runner(bronze_df(spark), "quarantine", pks=["sku"], columns=cols)
    out = r.run(ds, "b", "e1", WriteMode.MERGE)
    # the sku rules now miss their column (renamed), so only the price rule and the currency rule run
    assert {s.check_name for s in out.skipped} >= {"sku_present", "sku_unique"}
    silver = next(w for w in cap["writes"] if "demo_silver" in w["table"])
    assert "product_sku" in silver["columns"] and "sku" not in silver["columns"]
    assert silver["keys"] == ["product_sku"]
    assert {row["currency"] for row in silver["rows"]} == {"***"}
    assert str(silver["rows"][0]["price"]) in ("43.50", "38.00", "12.00", "44.00")


def test_off_mode_and_empty_input(spark, make_runner):
    r, ds, cap = make_runner(bronze_df(spark), "off")
    out = r.run(ds, "b", "e1", WriteMode.OVERWRITE)
    assert out.valid_rows == 5 and len(cap["writes"]) == 1 and out.checks_applied == 0
    empty = bronze_df(spark).limit(0)
    r2, ds2, cap2 = make_runner(empty, "quarantine")
    assert r2.run(ds2, "b", "e1", WriteMode.OVERWRITE).status == "Skipped" and not cap2["writes"]


def test_engine_error_fail_open_passes_rows(spark, make_runner):
    r, ds, cap = make_runner(bronze_df(spark), "quarantine")
    r.engine_factory = lambda s: (_ for _ in ()).throw(RuntimeError("DQX exploded"))
    out = r.run(ds, "b", "e1", WriteMode.OVERWRITE)
    assert out.status == "ENGINE_ERROR" and len(cap["writes"][0]["rows"]) == 5


def test_custom_checks_on_spark(spark):
    from mdif.dq.custom_checks import CORE_CUSTOM_CHECKS
    df = spark.createDataFrame([("a@b.com", "5", "2026-01-01", "2026-02-01"), ("bad", "x", "2026-03-01", "2026-02-01"),
                                (None, None, None, None)], "email STRING, n STRING, s STRING, e STRING")
    checks = [
        {"name": "email", "criticality": "error", "check": {"function": "is_valid_email_basic", "arguments": {"column": "email"}}},
        {"name": "num", "criticality": "error", "check": {"function": "is_non_negative_number", "arguments": {"column": "n"}}},
        {"name": "order", "criticality": "warn", "check": {"function": "is_date_ordered",
                                                           "arguments": {"start_column": "s", "end_column": "e"}}},
    ]
    assert not DQEngine.validate_checks(checks, custom_check_functions=CORE_CUSTOM_CHECKS).has_errors
    out = DQEngine(MagicMock(spec=WorkspaceClient), spark=spark).apply_checks_by_metadata(
        df, checks, custom_check_functions=CORE_CUSTOM_CHECKS)
    rows = (out[0] if isinstance(out, tuple) else out).collect()
    names = [sorted(e["name"] for e in (r["_errors"] or [])) for r in rows]
    assert names == [[], ["email", "num"], ["email"]]          # NULL number passes, NULL email fails
    assert [len(r["_warnings"] or []) for r in rows] == [0, 1, 1]
