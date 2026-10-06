"""JDBC connector over Databricks' bundled Spark connectors (serverless-safe, no JARs).

    spark.read.format("sqlserver" | "postgresql" | "mysql")
         .option("host", ...).option("port", ...).option("database", ...)
         .option("user", ...).option("password", ...)
         .option("dbtable", "(<SELECT ...>) AS mdif_q")      # subquery so partitioned reads work
"""

from __future__ import annotations

import re
from typing import Any

from mdif.config.enums import AuthType, ConnectorType, LoadType
from mdif.connectors.base import (
    BaseConnector,
    ReadRequest,
    ReadResult,
    SourceObject,
    TestResult,
    register_connector,
)
from mdif.connectors.jdbc.dialects import DIALECTS, Dialect, build_source_query
from mdif.logging.error_classifier import MdifConfigError, classify

_WM_NAME = re.compile(r"(modif|updat|changed|last_?mod|lastupdate|row_?ver|_ts$|timestamp)", re.IGNORECASE)
_WM_TYPES = {"datetime", "datetime2", "smalldatetime", "datetimeoffset", "timestamp",
             "timestamp without time zone", "timestamp with time zone", "date"}


@register_connector(ConnectorType.SQLSERVER, ConnectorType.POSTGRESQL, ConnectorType.LAKEBASE,
                    ConnectorType.MYSQL)
class JdbcConnector(BaseConnector):
    capabilities = frozenset({"batch", "incremental", "discover", "parallel_read", "dynamic_database"})

    # ------------------------------------------------------------------ plumbing
    @property
    def dialect(self) -> Dialect:
        return DIALECTS[self.connection.connector_type]

    def _base_options(self, database: str | None) -> dict[str, str]:
        c = self.connection
        if c.auth_type == AuthType.UC_CONNECTION:
            raise MdifConfigError(
                "MdifConfigError: uc_connection auth for JDBC sources arrives with the governed-connection "
                "phase; use auth_type=user_password with secrets for now"
            )
        if c.auth_type != AuthType.USER_PASSWORD:
            raise MdifConfigError(f"MdifConfigError: {c.connector_type} supports auth_type=user_password in v1")
        opts = {
            "host": str(c.host),
            "port": str(c.port),
            "user": self.secret("user"),
            "password": self.secret("password"),
        }
        db = database or c.database
        if db:
            opts["database"] = db
        for k, v in (c.options or {}).items():  # e.g. encrypt, trustServerCertificate, loginTimeout, sslmode
            opts[str(k)] = str(v).lower() if isinstance(v, bool) else str(v)
        return opts

    def _reader(self, sql: str, database: str | None = None, extra: dict[str, str] | None = None):
        r = self.spark.read.format(self.dialect.spark_format)
        for k, v in {**self._base_options(database), **(extra or {})}.items():
            r = r.option(k, v)
        return r.option("dbtable", f"({sql}) AS mdif_q").load()

    def _rows(self, sql: str, database: str | None = None) -> list[dict[str, Any]]:
        return [row.asDict() for row in self._reader(sql, database).collect()]

    # ------------------------------------------------------------------ contract
    def test_connection(self) -> TestResult:
        try:
            rows, ms = self.timed(lambda: self._rows("SELECT 1 AS ok"))
            ok = bool(rows) and int(rows[0]["ok"]) == 1
            return TestResult(ok, ms, f"connected to {self.connection.host}:{self.connection.port}"
                                      f"/{self.connection.database or ''}")
        except Exception as exc:  # noqa: BLE001 - surfaced as a result, not raised
            info = classify(exc)
            return TestResult(False, 0, f"{info.category}: {info.message[:500]}", {"category": str(info.category)})

    def resolve_database(self) -> str | None:
        c = self.connection
        if not c.is_dynamic_database:
            return c.database
        rows = self._rows(self.dialect.resolve_database_sql(c.database_name_pattern or ""),
                          database=_bootstrap_db(c.connector_type))
        if not rows:
            raise MdifConfigError(f"MdifConfigError: no database matches pattern '{c.database_name_pattern}'")
        return rows[0]["database_name"]

    def discover(self, pattern: str | None = None) -> list[SourceObject]:
        """List tables with columns, primary keys and a suggested watermark column.

        pattern is a SQL LIKE pattern on the schema name (e.g. 'sales%'); None lists all user schemas.
        """
        d = self.dialect
        tables = self._rows(d.list_tables_sql(self.connection.database, pattern))
        columns = self._rows(d.list_columns_sql(pattern))
        try:
            pks = self._rows(d.list_primary_keys_sql())
        except Exception:  # noqa: BLE001 - some users cannot read constraints; PKs are only a suggestion
            pks = []
        by_table: dict[tuple[str, str], SourceObject] = {
            (t["table_schema"], t["table_name"]): SourceObject(t["table_schema"], t["table_name"]) for t in tables
        }
        for c in sorted(columns, key=lambda r: int(r["ordinal_position"])):
            obj = by_table.get((c["table_schema"], c["table_name"]))
            if obj is not None:
                obj.columns.append({"name": c["column_name"], "data_type": c["data_type"],
                                    "nullable": str(c["is_nullable"]).upper() == "YES"})
        for p in sorted(pks, key=lambda r: int(r["ordinal_position"])):
            obj = by_table.get((p["table_schema"], p["table_name"]))
            if obj is not None:
                obj.primary_keys.append(p["column_name"])
        for obj in by_table.values():
            obj.suggested_watermark = suggest_watermark(obj.columns, self.connection.connector_type)
        return list(by_table.values())

    def read_batch(self, request: ReadRequest) -> ReadResult:
        ds = request.dataset
        q = build_source_query(self.dialect, ds, request.effective_load_type, request.watermark_from,
                               request.reload_from, request.reload_to)
        extra: dict[str, str] = {}
        if ds.fetch_size:
            extra["fetchsize"] = str(ds.fetch_size)
        if ds.num_partitions and ds.partition_column and request.effective_load_type == LoadType.FULL:
            # partitioned reads only for full scans; incremental slices are small and a bad bound
            # would silently skew partitions
            extra.update(partitionColumn=ds.partition_column, lowerBound=str(ds.lower_bound),
                         upperBound=str(ds.upper_bound), numPartitions=str(ds.num_partitions))
        df = self._reader(q.sql, request.resolved_database, extra)
        return ReadResult(df=df, source_query=q.sql, has_watermark_column=q.has_watermark_column,
                          notes={"spark_format": self.dialect.spark_format, **{k: v for k, v in extra.items()}})


def suggest_watermark(columns: list[dict[str, Any]], connector_type: ConnectorType) -> str | None:
    """Pick the most likely change-tracking column: rowversion first (SQL Server), then a named datetime."""
    if connector_type == ConnectorType.SQLSERVER:
        for c in columns:
            if str(c["data_type"]).lower() in ("timestamp", "rowversion"):
                return c["name"]
    candidates = [c for c in columns
                  if str(c["data_type"]).lower() in _WM_TYPES and _WM_NAME.search(str(c["name"]))]
    candidates.sort(key=lambda c: (0 if re.search("modif|updat", c["name"], re.I) else 1, c["name"]))
    return candidates[0]["name"] if candidates else None


def _bootstrap_db(ct: ConnectorType) -> str:
    return {ConnectorType.SQLSERVER: "master", ConnectorType.POSTGRESQL: "postgres",
            ConnectorType.LAKEBASE: "postgres"}.get(ct, "")
