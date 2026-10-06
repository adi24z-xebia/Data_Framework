"""Unity Catalog table connector: tables and views in another catalog or schema of the same metastore.

Use it for data that is already in Databricks (another team's catalog, Delta Sharing shares mounted as a
catalog, Lakehouse Federation foreign catalogs) and for the built-in demo ERP source, which needs no
external database. connection.database is the source catalog; dataset.source_schema/source_object name
the table. source_query may be Spark SQL; ${catalog} in it is replaced with the source catalog.

Incremental reads compute _mdif_watermark = COALESCE(primary, secondary) and filter on it in Spark, with the
same typed, validated watermark values as the JDBC connector.
"""

from __future__ import annotations

from typing import Any

from mdif.config.enums import ConnectorType, LoadType, WatermarkType
from mdif.config.models import DatasetConfig
from mdif.connectors.base import (
    WATERMARK_COL,
    BaseConnector,
    ReadRequest,
    ReadResult,
    SourceObject,
    TestResult,
    register_connector,
)
from mdif.connectors.jdbc.connector import suggest_watermark
from mdif.connectors.jdbc.dialects import apply_lookback, parse_watermark
from mdif.logging.error_classifier import MdifConfigError, classify
from mdif.utils.sql import qualify, sql_literal


def _col(name: str) -> Any:
    from pyspark.sql import functions as F

    return F.col("`" + name.replace("`", "``") + "`")


def watermark_frame(df: Any, ds: DatasetConfig, effective_load_type: LoadType, watermark_from: str | None,
                    reload_from: str | None, reload_to: str | None) -> tuple[Any, bool]:
    """Add _mdif_watermark and apply the incremental / reload filter. Returns (df, has_watermark_column)."""
    from pyspark.sql import functions as F

    if not ds.watermark_column:
        if effective_load_type == LoadType.INCREMENTAL and (watermark_from or reload_from or reload_to):
            raise MdifConfigError(f"MdifConfigError: INCREMENTAL dataset '{ds.dataset_id}' has no watermark_column")
        return df, False
    wm_type = ds.watermark_type or WatermarkType.TIMESTAMP
    if wm_type == WatermarkType.ROWVERSION:
        raise MdifConfigError("MdifConfigError: rowversion watermarks exist only in SQL Server; use a timestamp or integer")
    wm = _col(ds.watermark_column)
    if ds.watermark_column_secondary:
        wm = F.coalesce(wm, _col(ds.watermark_column_secondary))
    df = df.withColumn(WATERMARK_COL, wm)
    if reload_from or reload_to:
        if reload_from:
            df = df.where(F.col(WATERMARK_COL) >= F.lit(parse_watermark(reload_from, wm_type)))
        if reload_to:
            df = df.where(F.col(WATERMARK_COL) < F.lit(parse_watermark(reload_to, wm_type)))
    elif effective_load_type == LoadType.INCREMENTAL and watermark_from is not None:
        value = apply_lookback(parse_watermark(watermark_from, wm_type), ds.lookback_minutes)
        df = df.where(F.col(WATERMARK_COL) > F.lit(value))
    return df, True


@register_connector(ConnectorType.UC_TABLE)
class UCTableConnector(BaseConnector):
    capabilities = frozenset({"batch", "incremental", "discover"})

    @property
    def catalog(self) -> str:
        return str(self.connection.database)

    def _rows(self, sql: str) -> list[dict[str, Any]]:
        return [r.asDict() for r in self.spark.sql(sql).collect()]

    def test_connection(self) -> TestResult:
        try:
            rows, ms = self.timed(lambda: self._rows(
                f"SELECT count(*) AS n FROM {qualify(self.catalog)}.information_schema.schemata"))
            return TestResult(True, ms, f"catalog {self.catalog}: {rows[0]['n']} schema(s) visible")
        except Exception as exc:  # noqa: BLE001
            info = classify(exc)
            return TestResult(False, 0, f"{info.category}: {info.message[:500]}", {"category": str(info.category)})

    def discover(self, pattern: str | None = None) -> list[SourceObject]:
        cat = qualify(self.catalog)
        where = "table_schema <> 'information_schema'" + (
            f" AND table_schema LIKE {sql_literal(pattern)}" if pattern else "")
        tables = self._rows(f"SELECT table_schema, table_name, table_type FROM {cat}.information_schema.tables "
                            f"WHERE {where} ORDER BY table_schema, table_name")
        cols = self._rows(f"SELECT table_schema, table_name, column_name, data_type, is_nullable, ordinal_position "
                          f"FROM {cat}.information_schema.columns WHERE {where}")
        try:
            pks = self._rows(
                f"SELECT k.table_schema, k.table_name, k.column_name, k.ordinal_position "
                f"FROM {cat}.information_schema.table_constraints tc "
                f"JOIN {cat}.information_schema.key_column_usage k ON k.constraint_name = tc.constraint_name "
                f"AND k.table_schema = tc.table_schema AND k.table_name = tc.table_name "
                f"WHERE tc.constraint_type = 'PRIMARY KEY'")
        except Exception:  # noqa: BLE001 - informational constraints are optional
            pks = []
        objs = {(t["table_schema"], t["table_name"]): SourceObject(t["table_schema"], t["table_name"],
                                                                   str(t["table_type"]))
                for t in tables}
        for c in sorted(cols, key=lambda r: int(r["ordinal_position"])):
            o = objs.get((c["table_schema"], c["table_name"]))
            if o is not None:
                o.columns.append({"name": c["column_name"], "data_type": str(c["data_type"]).lower(),
                                  "nullable": str(c["is_nullable"]).upper() == "YES"})
        for p in sorted(pks, key=lambda r: int(r["ordinal_position"])):
            o = objs.get((p["table_schema"], p["table_name"]))
            if o is not None:
                o.primary_keys.append(p["column_name"])
        for o in objs.values():
            o.suggested_watermark = suggest_watermark(o.columns, ConnectorType.UC_TABLE)
        return list(objs.values())

    def read_batch(self, request: ReadRequest) -> ReadResult:
        ds = request.dataset
        if ds.source_query:
            sql = ds.source_query.replace("${catalog}", qualify(self.catalog)).strip().rstrip(";")
            df, described = self.spark.sql(sql), sql
        else:
            if not ds.source_schema:
                raise MdifConfigError(f"MdifConfigError: uc_table dataset '{ds.dataset_id}' needs source_schema")
            name = qualify(self.catalog, ds.source_schema, ds.source_object)
            df, described = self.spark.table(name), f"SELECT * FROM {name}"
        df, has_wm = watermark_frame(df, ds, request.effective_load_type, request.watermark_from,
                                     request.reload_from, request.reload_to)
        if has_wm and request.watermark_from and request.effective_load_type == LoadType.INCREMENTAL:
            described += f" WHERE {ds.watermark_column} > '{request.watermark_from}' (minus {ds.lookback_minutes} min)"
        return ReadResult(df=df, source_query=described, has_watermark_column=has_wm,
                          notes={"catalog": self.catalog})
