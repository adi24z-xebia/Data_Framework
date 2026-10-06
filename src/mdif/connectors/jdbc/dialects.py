"""SQL dialects for the JDBC connectors and the source-query builder.

Replaces MOHESR usp_build_source_query. Differences that matter:
  * watermark values are parsed and re-rendered from their type (timestamp, date, integer,
    rowversion), so a malformed value raises instead of reaching the database;
  * identifiers are quoted per dialect ([x] for SQL Server, "x" for Postgres, `x` for MySQL);
  * the COALESCE(primary, secondary) watermark from MOHESR is a computed column, _mdif_watermark,
    so the engine computes the next watermark from exactly what was read.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from mdif.config.enums import ConnectorType, LoadType, WatermarkType
from mdif.config.models import DatasetConfig
from mdif.connectors.base import WATERMARK_COL
from mdif.logging.error_classifier import MdifConfigError


@dataclass(frozen=True)
class Dialect:
    name: str
    spark_format: str            # bundled Spark connector name

    # identifiers and literals ---------------------------------------------------------------------
    def quote(self, ident: str) -> str:
        raise NotImplementedError

    def string(self, value: str) -> str:
        return "'" + str(value).replace("'", "''") + "'"

    def timestamp(self, value: datetime) -> str:
        raise NotImplementedError

    def date(self, value: date) -> str:
        raise NotImplementedError

    def rowversion_expr(self, quoted_col: str) -> str:
        raise MdifConfigError(f"MdifConfigError: watermark_type=rowversion is only supported for SQL Server, not {self.name}")

    def limit(self, select_sql: str, n: int) -> str:
        return f"{select_sql} LIMIT {int(n)}"

    # catalog queries ---------------------------------------------------------------------------
    def list_tables_sql(self, database: str | None, schema_like: str | None) -> str:
        where = ["t.table_type = 'BASE TABLE'"] + self._system_schema_filter()
        if schema_like:
            where.append(f"t.table_schema LIKE {self.string(schema_like)}")
        return ("SELECT t.table_schema AS table_schema, t.table_name AS table_name "
                "FROM information_schema.tables t WHERE " + " AND ".join(where) +
                " ORDER BY t.table_schema, t.table_name")

    def list_columns_sql(self, schema_like: str | None) -> str:
        where = self._system_schema_filter("c")
        if schema_like:
            where.append(f"c.table_schema LIKE {self.string(schema_like)}")
        clause = (" WHERE " + " AND ".join(where)) if where else ""
        return ("SELECT c.table_schema AS table_schema, c.table_name AS table_name, c.column_name AS column_name, "
                "c.data_type AS data_type, c.is_nullable AS is_nullable, c.ordinal_position AS ordinal_position "
                f"FROM information_schema.columns c{clause}")

    def list_primary_keys_sql(self) -> str:
        return ("SELECT k.table_schema AS table_schema, k.table_name AS table_name, k.column_name AS column_name, "
                "k.ordinal_position AS ordinal_position "
                "FROM information_schema.table_constraints tc "
                "JOIN information_schema.key_column_usage k "
                "  ON k.constraint_name = tc.constraint_name AND k.table_schema = tc.table_schema "
                " AND k.table_name = tc.table_name "
                "WHERE tc.constraint_type = 'PRIMARY KEY'")

    def resolve_database_sql(self, like_pattern: str) -> str:
        raise MdifConfigError(f"MdifConfigError: dynamic databases are not supported for {self.name}")

    def _system_schema_filter(self, alias: str = "t") -> list[str]:
        return []


class SqlServerDialect(Dialect):
    def quote(self, ident: str) -> str:
        return "[" + str(ident).replace("]", "]]") + "]"

    def timestamp(self, value: datetime) -> str:
        return f"CAST({self.string(value.strftime('%Y-%m-%d %H:%M:%S.%f'))} AS DATETIME2(7))"

    def date(self, value: date) -> str:
        return f"CAST({self.string(value.isoformat())} AS DATE)"

    def rowversion_expr(self, quoted_col: str) -> str:
        return f"CAST({quoted_col} AS BIGINT)"

    def limit(self, select_sql: str, n: int) -> str:
        assert select_sql.upper().startswith("SELECT ")
        return f"SELECT TOP {int(n)} " + select_sql[7:]

    def resolve_database_sql(self, like_pattern: str) -> str:
        return (f"SELECT TOP 1 name AS database_name FROM sys.databases "
                f"WHERE name LIKE {self.string(like_pattern)} AND state_desc = 'ONLINE' ORDER BY name DESC")

    def _system_schema_filter(self, alias: str = "t") -> list[str]:
        return [f"{alias}.table_schema NOT IN ('sys', 'INFORMATION_SCHEMA')"]


class PostgresDialect(Dialect):
    def quote(self, ident: str) -> str:
        return '"' + str(ident).replace('"', '""') + '"'

    def timestamp(self, value: datetime) -> str:
        return f"CAST({self.string(value.strftime('%Y-%m-%d %H:%M:%S.%f'))} AS TIMESTAMP)"

    def date(self, value: date) -> str:
        return f"CAST({self.string(value.isoformat())} AS DATE)"

    def resolve_database_sql(self, like_pattern: str) -> str:
        return (f"SELECT datname AS database_name FROM pg_database WHERE datname LIKE {self.string(like_pattern)} "
                f"AND NOT datistemplate ORDER BY datname DESC LIMIT 1")

    def _system_schema_filter(self, alias: str = "t") -> list[str]:
        return [f"{alias}.table_schema NOT IN ('pg_catalog', 'information_schema')"]


class MySqlDialect(Dialect):
    def quote(self, ident: str) -> str:
        return "`" + str(ident).replace("`", "``") + "`"

    def string(self, value: str) -> str:
        return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"

    def timestamp(self, value: datetime) -> str:
        return f"CAST({self.string(value.strftime('%Y-%m-%d %H:%M:%S.%f'))} AS DATETIME(6))"

    def date(self, value: date) -> str:
        return f"CAST({self.string(value.isoformat())} AS DATE)"

    def _system_schema_filter(self, alias: str = "t") -> list[str]:
        return [f"{alias}.table_schema NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys')"]


DIALECTS: dict[ConnectorType, Dialect] = {
    ConnectorType.SQLSERVER: SqlServerDialect("sqlserver", "sqlserver"),
    ConnectorType.POSTGRESQL: PostgresDialect("postgresql", "postgresql"),
    ConnectorType.LAKEBASE: PostgresDialect("lakebase", "postgresql"),
    ConnectorType.MYSQL: MySqlDialect("mysql", "mysql"),
}


# ---------------------------------------------------------------------------------------------- values
def parse_watermark(value: str, wm_type: WatermarkType) -> datetime | date | int:
    """Parse a stored watermark. Raises MdifConfigError (never retried) on anything malformed."""
    text = str(value).strip()
    try:
        if wm_type == WatermarkType.TIMESTAMP:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if dt.tzinfo is not None:
                dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
            return dt
        if wm_type == WatermarkType.DATE:
            return date.fromisoformat(text[:10])
        if wm_type in (WatermarkType.INTEGER, WatermarkType.ROWVERSION):
            return int(text)
    except ValueError as exc:
        raise MdifConfigError(f"MdifConfigError: watermark '{value}' is not a valid {wm_type}") from exc
    raise MdifConfigError(f"MdifConfigError: unknown watermark_type {wm_type}")


def apply_lookback(value: datetime | date | int, minutes: int) -> datetime | date | int:
    if minutes and isinstance(value, datetime):
        return value - timedelta(minutes=minutes)
    return value


def render_watermark(dialect: Dialect, value: datetime | date | int) -> str:
    if isinstance(value, datetime):
        return dialect.timestamp(value)
    if isinstance(value, date):
        return dialect.date(value)
    return str(int(value))


def format_watermark(value: object) -> str | None:
    """Turn a max() result from Spark into the string stored in ctl.watermark_history."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):  # raw rowversion, should not happen (we CAST to BIGINT)
        return str(int.from_bytes(value, "big"))
    return str(value)


# ---------------------------------------------------------------------------------------------- query
@dataclass(frozen=True)
class SourceQuery:
    sql: str
    has_watermark_column: bool


def watermark_expression(dialect: Dialect, ds: DatasetConfig) -> str | None:
    if not ds.watermark_column:
        return None
    col = dialect.quote(ds.watermark_column)
    if ds.watermark_type == WatermarkType.ROWVERSION:
        if ds.watermark_column_secondary:
            raise MdifConfigError("MdifConfigError: rowversion watermarks cannot have a secondary column")
        return dialect.rowversion_expr(col)
    if ds.watermark_column_secondary:
        return f"COALESCE({col}, {dialect.quote(ds.watermark_column_secondary)})"
    return col


def build_source_query(dialect: Dialect, ds: DatasetConfig, effective_load_type: LoadType,
                       watermark_from: str | None = None, reload_from: str | None = None,
                       reload_to: str | None = None) -> SourceQuery:
    """SELECT for one read. Always a single statement usable as a JDBC subquery."""
    if ds.source_query:
        base = f"({ds.source_query.strip().rstrip(';')}) AS src"
    else:
        if not ds.source_object:
            raise MdifConfigError(f"MdifConfigError: dataset '{ds.dataset_id}' has no source_object")
        obj = dialect.quote(ds.source_object)
        base = (f"{dialect.quote(ds.source_schema)}.{obj}" if ds.source_schema else obj) + " AS src"

    wm_expr = watermark_expression(dialect, ds)
    select = f"SELECT src.*, {wm_expr} AS {dialect.quote(WATERMARK_COL)} FROM {base}" if wm_expr \
        else f"SELECT src.* FROM {base}"

    wm_type = ds.watermark_type or WatermarkType.TIMESTAMP
    where: list[str] = []
    if reload_from or reload_to:
        if not wm_expr:
            raise MdifConfigError(f"MdifConfigError: reload window needs a watermark_column on '{ds.dataset_id}'")
        if reload_from:
            where.append(f"{wm_expr} >= {render_watermark(dialect, parse_watermark(reload_from, wm_type))}")
        if reload_to:
            where.append(f"{wm_expr} < {render_watermark(dialect, parse_watermark(reload_to, wm_type))}")
    elif effective_load_type == LoadType.INCREMENTAL and watermark_from is not None:
        if not wm_expr:
            raise MdifConfigError(f"MdifConfigError: INCREMENTAL dataset '{ds.dataset_id}' has no watermark_column")
        value = apply_lookback(parse_watermark(watermark_from, wm_type), ds.lookback_minutes)
        where.append(f"{wm_expr} > {render_watermark(dialect, value)}")

    sql = select + (" WHERE " + " AND ".join(where) if where else "")
    return SourceQuery(sql=sql, has_watermark_column=wm_expr is not None)
