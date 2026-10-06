import pytest

from mdif.config.enums import ConnectorType, LoadType
from mdif.config.models import DatasetConfig
from mdif.connectors.jdbc.connector import suggest_watermark
from mdif.connectors.jdbc.dialects import (
    DIALECTS,
    build_source_query,
    format_watermark,
    parse_watermark,
)
from mdif.logging.error_classifier import MdifConfigError

MSSQL = DIALECTS[ConnectorType.SQLSERVER]
PG = DIALECTS[ConnectorType.POSTGRESQL]


def ds(**kw):
    base = dict(project_code="demo", dataset_id="orders", source_system_code="erp", connection_id="c",
                source_schema="sales", source_object="sales_orders")
    base.update(kw)
    return DatasetConfig(**base)


def test_full_select_without_watermark():
    q = build_source_query(MSSQL, ds(), LoadType.FULL)
    assert q.sql == "SELECT src.* FROM [sales].[sales_orders] AS src"
    assert not q.has_watermark_column


def test_incremental_with_secondary_and_lookback_sqlserver():
    d = ds(load_type="INCREMENTAL", watermark_column="modified_at", watermark_column_secondary="created_at",
           lookback_minutes=5, primary_keys=["order_id"])
    q = build_source_query(MSSQL, d, LoadType.INCREMENTAL, watermark_from="2026-10-05 10:00:00")
    assert q.sql == ("SELECT src.*, COALESCE([modified_at], [created_at]) AS [_mdif_watermark] "
                     "FROM [sales].[sales_orders] AS src WHERE COALESCE([modified_at], [created_at]) > "
                     "CAST('2026-10-05 09:55:00.000000' AS DATETIME2(7))")
    assert q.has_watermark_column


def test_first_run_of_incremental_reads_all_but_computes_watermark():
    d = ds(load_type="INCREMENTAL", watermark_column="modified_at")
    q = build_source_query(MSSQL, d, LoadType.FULL)
    assert "WHERE" not in q.sql and "[_mdif_watermark]" in q.sql


def test_rowversion_sqlserver_and_rejected_elsewhere():
    d = ds(load_type="INCREMENTAL", watermark_column="row_ver", watermark_type="rowversion")
    q = build_source_query(MSSQL, d, LoadType.INCREMENTAL, watermark_from="123456")
    assert q.sql.endswith("WHERE CAST([row_ver] AS BIGINT) > 123456")
    with pytest.raises(MdifConfigError):
        build_source_query(PG, d, LoadType.INCREMENTAL, watermark_from="1")


def test_custom_query_is_wrapped_and_postgres_quoting():
    d = ds(source_query="SELECT * FROM finance.invoices;", load_type="INCREMENTAL", watermark_column="Modified At")
    q = build_source_query(PG, d, LoadType.INCREMENTAL, watermark_from="2026-10-05T10:00:00Z")
    assert q.sql.startswith('SELECT src.*, "Modified At" AS "_mdif_watermark" FROM (SELECT * FROM finance.invoices) AS src')
    assert q.sql.endswith("> CAST('2026-10-05 10:00:00.000000' AS TIMESTAMP)")


def test_reload_window():
    d = ds(load_type="INCREMENTAL", watermark_column="modified_at")
    q = build_source_query(MSSQL, d, LoadType.INCREMENTAL, reload_from="2026-10-01", reload_to="2026-10-02")
    assert ">= CAST('2026-10-01 00:00:00.000000' AS DATETIME2(7))" in q.sql
    assert "< CAST('2026-10-02 00:00:00.000000' AS DATETIME2(7))" in q.sql


@pytest.mark.parametrize("bad", ["2026-13-01", "'; DROP TABLE x; --", "yesterday"])
def test_malformed_watermark_never_reaches_sql(bad):
    d = ds(load_type="INCREMENTAL", watermark_column="modified_at")
    with pytest.raises(MdifConfigError):
        build_source_query(MSSQL, d, LoadType.INCREMENTAL, watermark_from=bad)


def test_identifier_injection_is_quoted():
    d = ds(source_object="t]; DROP TABLE x; --")
    assert "[t]]; DROP TABLE x; --]" in build_source_query(MSSQL, d, LoadType.FULL).sql


def test_parse_and_format_watermarks():
    from datetime import datetime
    assert parse_watermark("2026-10-05T10:00:00+04:00", "timestamp") == datetime(2026, 10, 5, 6, 0)
    assert parse_watermark("42", "integer") == 42
    assert format_watermark(datetime(2026, 10, 5, 6, 0, 0, 5)) == "2026-10-05 06:00:00.000005"
    assert format_watermark(None) is None


def test_limit_and_resolve_database_sql():
    assert MSSQL.limit("SELECT a FROM t", 5) == "SELECT TOP 5 a FROM t"
    assert PG.limit("SELECT a FROM t", 5) == "SELECT a FROM t LIMIT 5"
    assert "LIKE 'CHEDS_20%'" in MSSQL.resolve_database_sql("CHEDS_20%")
    assert "''" in MSSQL.resolve_database_sql("x'y")


def test_suggest_watermark():
    cols = [{"name": "id", "data_type": "int"}, {"name": "created_at", "data_type": "datetime2"},
            {"name": "modified_at", "data_type": "datetime2"}]
    assert suggest_watermark(cols, ConnectorType.SQLSERVER) == "modified_at"
    assert suggest_watermark(cols + [{"name": "rv", "data_type": "timestamp"}], ConnectorType.SQLSERVER) == "rv"
    assert suggest_watermark([{"name": "id", "data_type": "int"}], ConnectorType.POSTGRESQL) is None
