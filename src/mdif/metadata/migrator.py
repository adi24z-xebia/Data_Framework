"""Applies versioned DDL migrations (V###__name.sql) to a project's catalog.

Applied versions are recorded in ctl._schema_version with a checksum. Re-running is a no-op;
an edited, already-applied migration is reported (never silently re-applied), because DDL
changes must ship as a new version.
"""

from __future__ import annotations

import hashlib
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from importlib import resources

from mdif import __version__
from mdif.config.naming import Naming
from mdif.metadata.executor import SqlExecutor
from mdif.utils.sql import render_template, split_statements, sql_literal

_NAME = re.compile(r"^V(\d{3})__([a-z0-9_]+)\.sql$")


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode("utf-8")).hexdigest()[:16]

    def statements(self, naming: Naming) -> list[str]:
        return split_statements(render_template(self.sql, naming.template_vars()))


@dataclass
class MigrationReport:
    applied: list[int] = field(default_factory=list)
    skipped: list[int] = field(default_factory=list)
    checksum_mismatch: list[int] = field(default_factory=list)


def load_migrations() -> list[Migration]:
    """Migrations packaged with mdif, ordered by version. Gaps or duplicates raise."""
    pkg = resources.files("mdif.metadata.migrations")
    found: list[Migration] = []
    for entry in pkg.iterdir():
        m = _NAME.match(entry.name)
        if m:
            found.append(Migration(int(m.group(1)), m.group(2), entry.read_text(encoding="utf-8")))
    found.sort(key=lambda mg: mg.version)
    versions = [mg.version for mg in found]
    if versions != list(range(1, len(versions) + 1)):
        raise RuntimeError(f"migration versions must be 1..n without gaps, found {versions}")
    return found


def version_table(naming: Naming) -> str:
    return naming.fq_table("meta", "_schema_version")


def ensure_version_table(executor: SqlExecutor, naming: Naming) -> None:
    executor.execute(
        f"""CREATE TABLE IF NOT EXISTS {version_table(naming)} (
  version INT NOT NULL, name STRING, checksum STRING, statements INT,
  applied_at TIMESTAMP, applied_by STRING, framework_version STRING, run_id STRING
) USING DELTA COMMENT 'mdif: applied DDL migrations'"""
    )


def applied_versions(executor: SqlExecutor, naming: Naming) -> dict[int, str]:
    rows = executor.query(f"SELECT version, checksum FROM {version_table(naming)}")
    return {int(r["version"]): r["checksum"] for r in rows}


def migrate(executor: SqlExecutor, naming: Naming, migrations: list[Migration] | None = None,
            log=print) -> MigrationReport:
    migrations = migrations if migrations is not None else load_migrations()
    ensure_version_table(executor, naming)
    done = applied_versions(executor, naming)
    report = MigrationReport()
    run_id = str(uuid.uuid4())
    user = executor.current_user()
    for mg in migrations:
        if mg.version in done:
            if done[mg.version] != mg.checksum:
                report.checksum_mismatch.append(mg.version)
                log(f"[migrate] V{mg.version:03d} {mg.name}: applied checksum {done[mg.version]} "
                    f"differs from packaged {mg.checksum}; ship DDL changes as a new version")
            else:
                report.skipped.append(mg.version)
            continue
        stmts = mg.statements(naming)
        log(f"[migrate] applying V{mg.version:03d} {mg.name} ({len(stmts)} statements)")
        for stmt in stmts:
            executor.execute(stmt)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        executor.execute(
            f"INSERT INTO {version_table(naming)} VALUES ("
            f"{mg.version}, {sql_literal(mg.name)}, {sql_literal(mg.checksum)}, {len(stmts)}, "
            f"{sql_literal(now)}, {sql_literal(user)}, {sql_literal(__version__)}, {sql_literal(run_id)})"
        )
        report.applied.append(mg.version)
    return report
