"""Built-in demo data, so a fresh deployment can show the whole flow with no external system.

* Demo ERP source: Delta tables in <catalog>.mdif_demo_erp (customers, products, sales_orders, order_lines,
  invoices) created by seed.sql, read through a `uc_table` connection whose options say seed_demo: true.
  changes.sql simulates source activity between loads (updates, inserts) to show incremental merges.
* Demo file drops: sample files for datasets whose connector_options name a demo folder,
  demo_files: <folder under mdif/demo_data/files> (true means partner_prices). Day-1 files are dropped at
  deploy; "drop the next demo file" adds day 2 (updates, new rows and, for some datasets, a new column).
  The retail-store folders (store_customers, store_products, store_orders) hold 1,000+ rows per file and
  are made by demo/generate_store_demo.py.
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


DEFAULT_DEMO_FOLDER = "partner_prices"


def demo_folder(ds: DatasetConfig) -> str | None:
    """The demo_data/files folder holding this dataset's sample drops, or None for a normal dataset."""
    v = (ds.connector_options or {}).get("demo_files")
    if v is None or v is False or str(v).strip().lower() in ("", "false", "0", "no"):
        return None
    return DEFAULT_DEMO_FOLDER if v is True or str(v).strip().lower() in ("true", "1", "yes") else str(v).strip()


def is_demo_file_dataset(ds: DatasetConfig) -> bool:
    return demo_folder(ds) is not None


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


def demo_files(folder: str = DEFAULT_DEMO_FOLDER) -> list[tuple[str, bytes]]:
    """Sample drops of one demo folder, in the order they should arrive (file names sort by date)."""
    path = resources.files("mdif.demo_data").joinpath("files").joinpath(folder)
    if not path.is_dir():
        raise FileNotFoundError(f"no demo files folder '{folder}' in mdif/demo_data/files")
    return sorted((f.name, f.read_bytes()) for f in path.iterdir() if f.name.endswith(".csv"))


def next_demo_file(existing_names: set[str] | list[str],
                   folder: str = DEFAULT_DEMO_FOLDER) -> tuple[str, bytes] | None:
    """The first demo file of a folder not yet dropped, or None when all are there."""
    have = set(existing_names)
    return next(((n, b) for n, b in demo_files(folder) if n not in have), None)


def summary(bundle_connections: list[ConnectionConfig], bundle_datasets: list[DatasetConfig]) -> dict[str, Any]:
    return {"demo_connections": [c.connection_id for c in bundle_connections if is_demo_connection(c)],
            "demo_file_datasets": [d.dataset_id for d in bundle_datasets if is_demo_file_dataset(d)]}
