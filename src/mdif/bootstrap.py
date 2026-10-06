"""Provision (or upgrade) a project in a workspace. Idempotent: safe to run on every deploy.

Steps, in order:
  1. CREATE CATALOG IF NOT EXISTS   (only when project.create_catalog; else the catalog must exist)
  2. CREATE SCHEMA IF NOT EXISTS    meta, logs, landing, bronze, dq, quarantine, silver
  3. CREATE VOLUME IF NOT EXISTS    meta.framework, meta.checkpoints, landing.raw
  4. apply pending migrations       (meta._schema_version tracks what ran)
  5. upsert the meta.project row
  6. seed the DQ rule library (dq.rule_definition) and custom-check registry (dq.custom_check)
  7. verify                         every table, view and Volume the migrations define exists; fail loudly if not
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from mdif import __version__
from mdif.config.models import ProjectConfig
from mdif.config.naming import LAYERS, VOLUMES, Naming
from mdif.dq.models import RuleDefinition, load_rule_seed
from mdif.metadata.executor import SqlExecutor
from mdif.metadata.migrator import MigrationReport, load_migrations, migrate
from mdif.metadata.repository import MetadataRepository, UpsertResult
from mdif.utils.sql import qualify, quote_ident, sql_literal, sql_string

_OBJECT = re.compile(r"^CREATE (?:TABLE IF NOT EXISTS|OR REPLACE VIEW) `[^`]+`\.`([^`]+)`\.`?(\w+)`?", re.I)


@dataclass
class BootstrapReport:
    catalog: str
    schemas: list[str] = field(default_factory=list)
    volumes: list[str] = field(default_factory=list)
    migrations: MigrationReport | None = None
    project: UpsertResult | None = None
    rules: UpsertResult | None = None
    custom_checks: int = 0
    verified: dict[str, list[str]] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "catalog": self.catalog,
            "schemas": self.schemas,
            "volumes": self.volumes,
            "migrations_applied": self.migrations.applied if self.migrations else [],
            "migrations_skipped": self.migrations.skipped if self.migrations else [],
            "migration_checksum_mismatch": self.migrations.checksum_mismatch if self.migrations else [],
            "project": vars(self.project) if self.project else None,
            "rules": vars(self.rules) if self.rules else None,
            "custom_checks": self.custom_checks,
            "verified": self.verified,
        }


def expected_objects(naming: Naming) -> dict[str, set[str]]:
    """{schema: {table or view}} defined by the packaged migrations, plus the migration history table."""
    out: dict[str, set[str]] = {naming.schema(layer): set() for layer in LAYERS}
    for m in load_migrations():
        for stmt in m.statements(naming):
            hit = _OBJECT.match(stmt.strip())
            if hit:
                out.setdefault(hit.group(1), set()).add(hit.group(2))
    out[naming.schema("meta")].add("_schema_version")
    return out


def verify(executor: SqlExecutor, naming: Naming) -> dict[str, list[str]]:
    """Check every expected table, view and Volume exists. Raises RuntimeError naming whatever is missing."""
    cat = qualify(naming.catalog)
    schemas = ", ".join(sql_literal(naming.schema(layer)) for layer in LAYERS)
    found: dict[str, set[str]] = {}
    for r in executor.query(f"SELECT table_schema, table_name FROM {cat}.information_schema.tables "
                            f"WHERE table_schema IN ({schemas})"):
        found.setdefault(r["table_schema"], set()).add(r["table_name"])
    vols: dict[str, set[str]] = {}
    for r in executor.query(f"SELECT volume_schema, volume_name FROM {cat}.information_schema.volumes "
                            f"WHERE volume_schema IN ({schemas})"):
        vols.setdefault(r["volume_schema"], set()).add(r["volume_name"])

    missing: list[str] = []
    verified: dict[str, list[str]] = {}
    for schema, names in expected_objects(naming).items():
        have = found.get(schema, set())
        missing += [f"{schema}.{n}" for n in sorted(names - have)]
        verified[schema] = sorted(names & have)
    for layer, volume, _purpose in VOLUMES:
        if volume not in vols.get(naming.schema(layer), set()):
            missing.append(f"{naming.schema(layer)}.{volume} (volume)")
    if missing:
        raise RuntimeError(
            f"bootstrap ran but {len(missing)} object(s) are missing in catalog '{naming.catalog}': "
            + ", ".join(missing)
            + ". Check the warehouse user's privileges on the catalog (USE CATALOG, CREATE SCHEMA, CREATE TABLE, "
              "CREATE VOLUME) and re-run Deploy."
        )
    return verified


def seed_custom_checks(executor: SqlExecutor, naming: Naming, rules: list[RuleDefinition]) -> int:
    """Register the custom check functions the rule library refers to, in dq.custom_check."""
    rows = sorted({(r.check_function, r.pack, r.description) for r in rules if r.is_custom})
    if not rows:
        return 0
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    module = {"core": "mdif.dq.custom_checks"}
    values = ",\n".join(
        f"({sql_literal(fn)}, {sql_literal(module.get(pack, f'packs.{pack}'))}, {sql_literal(pack)}, "
        f"{sql_literal(desc)}, true, {sql_literal(now)})" for fn, pack, desc in rows)
    t = naming.fq_table("dq", "custom_check")
    cols = ("function_name", "module", "pack", "description", "is_active", "registered_at")
    executor.execute(
        f"MERGE INTO {t} AS t USING (SELECT * FROM VALUES\n{values}\n AS s({', '.join(cols)})) AS s "
        f"ON t.function_name = s.function_name "
        f"WHEN MATCHED THEN UPDATE SET t.module = s.module, t.pack = s.pack, t.description = s.description, "
        f"t.is_active = s.is_active "
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(quote_ident(c) for c in cols)}) "
        f"VALUES ({', '.join('s.' + c for c in cols)})")
    return len(rows)


def bootstrap(executor: SqlExecutor, project: ProjectConfig, extra_rules: list[RuleDefinition] | None = None,
              seed_rules: bool = True, log=print) -> BootstrapReport:
    naming = Naming(project)
    report = BootstrapReport(catalog=naming.catalog)

    if project.create_catalog:
        log(f"[bootstrap] creating catalog {naming.catalog} if missing")
        executor.execute(f"CREATE CATALOG IF NOT EXISTS {qualify(naming.catalog)}")
    else:
        rows = executor.query(f"SHOW CATALOGS LIKE {sql_string(naming.catalog)}")
        if not rows:
            raise RuntimeError(
                f"catalog '{naming.catalog}' does not exist and create_catalog is false. Create it, set "
                f"create_catalog=true, or point the project at an existing catalog with a schema_prefix."
            )

    for layer in LAYERS:
        executor.execute(
            f"CREATE SCHEMA IF NOT EXISTS {naming.fq_schema(layer)} COMMENT {sql_string(f'mdif {layer} layer')}"
        )
        report.schemas.append(naming.schema(layer))
    log(f"[bootstrap] schemas ready: {report.schemas}")

    for layer, volume, purpose in VOLUMES:
        fq = naming.fq_table(layer, volume)
        executor.execute(f"CREATE VOLUME IF NOT EXISTS {fq} COMMENT {sql_string('mdif: ' + purpose)}")
        report.volumes.append(naming.volume_path(layer, volume))
    log(f"[bootstrap] volumes ready: {report.volumes}")

    report.migrations = migrate(executor, naming, log=log)

    repo = MetadataRepository(executor, naming, framework_version=__version__)
    report.project = repo.upsert("project", [project], source="bootstrap")

    if seed_rules:
        rules = load_rule_seed() + list(extra_rules or [])
        report.rules = repo.upsert("rule_definition", rules, source="bootstrap")
        report.custom_checks = seed_custom_checks(executor, naming, rules)
        log(f"[bootstrap] rule library: {vars(report.rules)}; custom checks registered: {report.custom_checks}")

    report.verified = verify(executor, naming)
    log(f"[bootstrap] verified {sum(len(v) for v in report.verified.values())} tables and views, "
        f"{len(VOLUMES)} volumes")
    log(f"[bootstrap] done for project '{project.project_code}' in catalog '{naming.catalog}'")
    return report
