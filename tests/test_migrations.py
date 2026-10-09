import re

import pytest
import sqlglot

from mdif.config.enums import RETRYABLE_CATEGORIES
from mdif.logging.run_logger import RunLogger
from mdif.metadata.executor import RecordingExecutor
from mdif.metadata.migrator import load_migrations, migrate
from mdif.metadata.repository import SPECS


def all_statements(naming):
    return [s for m in load_migrations() for s in m.statements(naming)]


def test_migrations_are_contiguous_and_render(naming):
    migs = load_migrations()
    assert [m.version for m in migs] == list(range(1, len(migs) + 1))
    for stmt in all_statements(naming):
        assert "${" not in stmt
        assert "`workspace`.`demo_" in stmt


def test_every_statement_parses_as_databricks_sql(naming):
    for stmt in all_statements(naming):
        try:
            sqlglot.parse_one(stmt, read="databricks")
        except sqlglot.errors.ParseError as e:  # pragma: no cover - shows the bad statement
            pytest.fail(f"does not parse:\n{stmt[:400]}\n{e}")


def test_ddl_is_idempotent(naming):
    for stmt in all_statements(naming):
        head = stmt.lstrip().upper()[:40]
        assert head.startswith(("CREATE TABLE IF NOT EXISTS", "CREATE OR REPLACE VIEW", "ALTER TABLE")), head
        if head.startswith("ALTER TABLE"):     # each ALTER migration runs once; one ADD COLUMNS per statement
            assert " ADD COLUMNS (" in stmt.upper(), stmt[:200]


def _ddl_columns(naming) -> dict[str, set[str]]:
    cols: dict[str, set[str]] = {}
    for stmt in all_statements(naming):
        m = re.match(r"CREATE TABLE IF NOT EXISTS `[^`]+`\.`[^`]+`\.(\w+) \((.*)\) USING DELTA", stmt, re.S)
        if not m:
            continue
        names = set()
        for line in m.group(2).splitlines():
            line = line.strip()
            if line:
                names.add(line.split()[0].strip("`"))
        cols[m.group(1)] = names
    for stmt in all_statements(naming):
        m = re.match(r"ALTER TABLE `[^`]+`\.`[^`]+`\.(\w+) ADD COLUMNS \((.*)\)\s*$", stmt.strip(), re.S)
        if m:
            for line in m.group(2).splitlines():
                if line.strip():
                    cols[m.group(1)].add(line.strip().split()[0].strip("`"))
    return cols


def test_models_and_ddl_agree(naming):
    cols = _ddl_columns(naming)
    for spec in SPECS.values():
        assert spec.table in cols, f"no DDL for {spec.table}"
        missing = set(spec.model.model_fields) - cols[spec.table]
        assert not missing, f"{spec.table} lacks columns for model fields {missing}"


def test_logger_columns_exist_in_ddl(naming):
    cols = _ddl_columns(naming)
    assert set(RunLogger.EXECUTION_COLUMNS) == cols["execution_log"]
    assert set(RunLogger.BATCH_COLUMNS) == cols["batch_run"]


def test_retry_view_matches_enum():
    v004 = next(m for m in load_migrations() if m.version == 4).sql
    listed = set(re.search(r"last_error_category IN \(([^)]*)\)", v004).group(1).replace("'", "").replace(" ", "").split(","))
    assert listed == {c.value for c in RETRYABLE_CATEGORIES}


def test_migrate_applies_then_skips(naming):
    applied: dict[int, str] = {}

    def responder(sql):
        if "SELECT version, checksum" in sql:
            return [{"version": v, "checksum": c} for v, c in applied.items()]
        return []

    x = RecordingExecutor(responder)
    report = migrate(x, naming, log=lambda *_: None)
    assert report.applied == [1, 2, 3, 4, 5]
    for m in load_migrations():
        applied[m.version] = m.checksum
    report2 = migrate(x, naming, log=lambda *_: None)
    assert report2.applied == [] and report2.skipped == [1, 2, 3, 4, 5]
    applied[2] = "different"
    report3 = migrate(x, naming, log=lambda *_: None)
    assert report3.checksum_mismatch == [2]
