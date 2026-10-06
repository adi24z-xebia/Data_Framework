"""Built-in demo data, so a fresh deployment can show the whole flow with no external system.

* Demo ERP source: Delta tables in <catalog>.mdif_demo_erp (customers, products, sales_orders, order_lines,
  invoices) created by seed.sql, read through a `uc_table` connection whose options say seed_demo: true.
  changes.sql simulates source activity between loads (updates, inserts) to show incremental merges.
* Demo file drops: sample partner price files for datasets whose connector_options say demo_files: true.
  The first file is dropped at deploy; the next one (with an extra column) shows schema drift.
"""

from __future__ import annotations

from importlib import resources
from typing import Any

from mdif.config.enums import ConnectorType
from mdif.config.models import ConnectionConfig, DatasetConfig
from mdif.metadata.executor import SqlExecutor
from mdif.utils.sql import qualify, render_template, split_statements

DEMO_SCHEMA = "mdif_demo_erp"
DEMO_TABLES = ("customers", "products", "sales_orders", "order_lines", "invoices")


def _sql(name: str) -> str:
    return resources.files("mdif.demo_data").joinpath(name).read_text(encoding="utf-8")


def demo_schema(conn: ConnectionConfig) -> str:
    return str((conn.options or {}).get("demo_schema") or DEMO_SCHEMA)


def is_demo_connection(conn: ConnectionConfig) -> bool:
    return conn.connector_type == ConnectorType.UC_TABLE and bool((conn.options or {}).get("seed_demo"))


def is_demo_file_dataset(ds: DatasetConfig) -> bool:
    return bool((ds.connector_options or {}).get("demo_files"))


def statements(name: str, catalog: str, schema: str = DEMO_SCHEMA) -> list[str]:
    return split_statements(render_template(_sql(name), {"src": qualify(catalog, schema)}))


def table_counts(executor: SqlExecutor, catalog: str, schema: str = DEMO_SCHEMA) -> dict[str, int]:
    union = " UNION ALL ".join(f"SELECT '{t}' AS t, count(*) AS n FROM {qualify(catalog, schema, t)}" for t in DEMO_TABLES)
    return {r["t"]: int(float(r["n"])) for r in executor.query(union)}


def seed_demo_source(executor: SqlExecutor, catalog: str, schema: str = DEMO_SCHEMA) -> dict[str, int]:
    """Create and fill the demo ERP tables if they are missing or empty. Returns row counts per table."""
    for stmt in statements("seed.sql", catalog, schema):
        executor.execute(stmt)
    return table_counts(executor, catalog, schema)


def simulate_source_changes(executor: SqlExecutor, catalog: str, schema: str = DEMO_SCHEMA) -> dict[str, int]:
    """Update and insert demo rows so the next incremental load has something to merge."""
    for stmt in statements("changes.sql", catalog, schema):
        executor.execute(stmt)
    return table_counts(executor, catalog, schema)


def demo_files() -> list[tuple[str, bytes]]:
    """Sample partner price drops, in the order they should arrive."""
    folder = resources.files("mdif.demo_data").joinpath("files").joinpath("partner_prices")
    return sorted((f.name, f.read_bytes()) for f in folder.iterdir() if f.name.endswith(".csv"))


def next_demo_file(existing_names: set[str] | list[str]) -> tuple[str, bytes] | None:
    """The first demo file not yet dropped, or None when all are there."""
    have = set(existing_names)
    return next(((n, b) for n, b in demo_files() if n not in have), None)


def summary(bundle_connections: list[ConnectionConfig], bundle_datasets: list[DatasetConfig]) -> dict[str, Any]:
    return {"demo_connections": [c.connection_id for c in bundle_connections if is_demo_connection(c)],
            "demo_file_datasets": [d.dataset_id for d in bundle_datasets if is_demo_file_dataset(d)]}
