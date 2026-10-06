"""Reads and writes control-table rows. Used by YAML import, the UI and the engine.

Writes are MERGE upserts that only touch rows whose content changed; each change bumps
config_version and appends a ctl.config_audit row with before/after JSON.
Column SQL types come from DESCRIBE TABLE, so the DDL in migrations stays the single source
of truth (no duplicated type lists in Python).
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, TypeVar

import yaml
from pydantic import BaseModel

from mdif.config.models import (
    ConnectionConfig,
    DatasetColumn,
    DatasetConfig,
    LoadGroup,
    ProjectBundle,
    ProjectConfig,
    SourceSystem,
    SourceSystemOverride,
)
from mdif.config.naming import Naming
from mdif.dq.models import RuleDefinition, RuleMapping
from mdif.logging.run_logger import new_id, utcnow
from mdif.metadata.executor import SqlExecutor
from mdif.utils.sql import quote_ident, sql_literal

M = TypeVar("M", bound=BaseModel)

AUDIT_COLUMNS = ("config_version", "created_at", "created_by", "updated_at", "updated_by")


@dataclass(frozen=True)
class TableSpec:
    layer: str
    table: str
    model: type[BaseModel]
    keys: tuple[str, ...]


SPECS: dict[str, TableSpec] = {
    "project": TableSpec("meta", "project", ProjectConfig, ("project_code",)),
    "source_system": TableSpec("meta", "source_system", SourceSystem, ("project_code", "source_system_code")),
    "connection": TableSpec("meta", "connection", ConnectionConfig, ("project_code", "connection_id")),
    "source_system_override": TableSpec("meta", "source_system_override", SourceSystemOverride,
                                        ("project_code", "connection_id", "schema_name")),
    "load_group": TableSpec("meta", "load_group", LoadGroup, ("project_code", "load_group_code")),
    "dataset": TableSpec("meta", "dataset", DatasetConfig, ("project_code", "dataset_id")),
    "dataset_column": TableSpec("meta", "dataset_column", DatasetColumn,
                                ("project_code", "dataset_id", "source_column")),
    "rule_definition": TableSpec("dq", "rule_definition", RuleDefinition, ("rule_code",)),
    "rule_mapping": TableSpec("dq", "rule_mapping", RuleMapping, ("project_code", "mapping_id")),
}

BUNDLE_ORDER = (
    ("source_systems", "source_system"),
    ("connections", "connection"),
    ("source_system_overrides", "source_system_override"),
    ("load_groups", "load_group"),
    ("datasets", "dataset"),
    ("dataset_columns", "dataset_column"),
    ("dq_rules", "rule_mapping"),
)


@dataclass
class UpsertResult:
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0

    def __add__(self, other: UpsertResult) -> UpsertResult:
        return UpsertResult(self.inserted + other.inserted, self.updated + other.updated,
                            self.unchanged + other.unchanged)


class MetadataRepository:
    CHUNK = 200

    def __init__(self, executor: SqlExecutor, naming: Naming, framework_version: str | None = None):
        self.x = executor
        self.n = naming
        self.framework_version = framework_version
        self._types: dict[str, dict[str, str]] = {}

    # ------------------------------------------------------------------ schema introspection
    def column_types(self, spec: TableSpec) -> dict[str, str]:
        fq = self.n.fq_table(spec.layer, spec.table)
        if fq not in self._types:
            rows = self.x.query(f"DESCRIBE TABLE {fq}")
            types: dict[str, str] = {}
            for r in rows:
                name = (r.get("col_name") or "").strip()
                if not name or name.startswith("#"):
                    break  # partition / clustering info starts after a blank or '#' row
                types[name] = r.get("data_type")
            self._types[fq] = types
        return self._types[fq]

    # ------------------------------------------------------------------ row conversion
    def _to_row(self, model: BaseModel, types: dict[str, str]) -> dict[str, Any]:
        row = model.model_dump(mode="json")
        if isinstance(model, ProjectConfig):
            row["framework_version"] = self.framework_version
        out = {}
        for col, value in row.items():
            if col not in types:
                raise KeyError(f"{type(model).__name__}.{col} has no column in the table; add a migration")
            if types[col].upper() == "STRING" and isinstance(value, (dict, list)):
                value = json.dumps(value, sort_keys=True)
            out[col] = value
        return out

    @staticmethod
    def _from_row(model_cls: type[M], row: dict[str, Any]) -> M:
        fields = model_cls.model_fields
        data: dict[str, Any] = {}
        for k, v in row.items():
            if k not in fields or v is None:
                continue
            ann = str(fields[k].annotation)
            if isinstance(v, str) and ("dict" in ann or "list" in ann):
                try:
                    v = json.loads(v)  # JSON columns, and arrays returned as text by the warehouse API
                except json.JSONDecodeError:
                    pass
            data[k] = v
        return model_cls(**data)

    # ------------------------------------------------------------------ writes
    def upsert(self, kind: str, models: Sequence[BaseModel], source: str = "api") -> UpsertResult:
        if not models:
            return UpsertResult()
        spec = SPECS[kind]
        types = self.column_types(spec)
        fq = self.n.fq_table(spec.layer, spec.table)
        rows = [self._to_row(m, types) for m in models]
        data_cols = list(rows[0].keys())
        existing = self._existing(spec, fq, rows, data_cols)
        user, now = self.x.current_user(), utcnow()

        changed, audit, result = [], [], UpsertResult()
        for row in rows:
            key = self._key(spec, row)
            before = existing.get(key)
            if before is not None and _same(before, row, data_cols):
                result.unchanged += 1
                continue
            changed.append(row)
            if before is None:
                result.inserted += 1
            else:
                result.updated += 1
            audit.append({
                "audit_id": new_id(), "project_code": row.get("project_code"), "table_name": spec.table,
                "record_key": key, "action": "insert" if before is None else "update",
                "before_json": json.dumps(before, sort_keys=True, default=str) if before else None,
                "after_json": json.dumps(row, sort_keys=True, default=str), "changed_by": user,
                "changed_at": now, "source": source,
            })

        for start in range(0, len(changed), self.CHUNK):
            self.x.execute(self._merge_sql(spec, fq, changed[start:start + self.CHUNK], data_cols, types, user, now))
        if audit:
            self._insert_audit(audit)
        return result

    def _key(self, spec: TableSpec, row: dict[str, Any]) -> str:
        return "|".join(str(row.get(k)) for k in spec.keys)

    def _existing(self, spec: TableSpec, fq: str, rows: list[dict[str, Any]],
                  data_cols: list[str]) -> dict[str, dict[str, Any]]:
        key_expr = "concat_ws('|', " + ", ".join(f"cast({quote_ident(k)} AS STRING)" for k in spec.keys) + ")"
        keys = sorted({self._key(spec, r) for r in rows})
        out: dict[str, dict[str, Any]] = {}
        for start in range(0, len(keys), 500):
            chunk = keys[start:start + 500]
            in_list = ", ".join(sql_literal(k) for k in chunk)
            sel = ", ".join(quote_ident(c) for c in data_cols)
            for r in self.x.query(f"SELECT {key_expr} AS _k, {sel} FROM {fq} WHERE {key_expr} IN ({in_list})"):
                k = r.pop("_k")
                out[k] = r
        return out

    def _merge_sql(self, spec: TableSpec, fq: str, rows: list[dict[str, Any]], data_cols: list[str],
                   types: dict[str, str], user: str, now: Any) -> str:
        selects = []
        for row in rows:
            cols = ", ".join(f"{sql_literal(row.get(c), types[c])} AS {quote_ident(c)}" for c in data_cols)
            selects.append(f"SELECT {cols}")
        source = "\nUNION ALL\n".join(selects)
        on = " AND ".join(f"t.{quote_ident(k)} = s.{quote_ident(k)}" for k in spec.keys)
        non_keys = [c for c in data_cols if c not in spec.keys]
        set_clause = ", ".join(f"t.{quote_ident(c)} = s.{quote_ident(c)}" for c in non_keys)
        has_audit = all(c in types for c in AUDIT_COLUMNS)
        if has_audit:
            set_clause += (f", t.`config_version` = coalesce(t.`config_version`, 0) + 1, "
                           f"t.`updated_at` = {sql_literal(now)}, t.`updated_by` = {sql_literal(user)}")
        ins_cols = list(data_cols) + (list(AUDIT_COLUMNS) if has_audit else [])
        ins_vals = [f"s.{quote_ident(c)}" for c in data_cols]
        if has_audit:
            ins_vals += ["1", sql_literal(now), sql_literal(user), sql_literal(now), sql_literal(user)]
        return (
            f"MERGE INTO {fq} AS t\nUSING (\n{source}\n) AS s\nON {on}\n"
            f"WHEN MATCHED THEN UPDATE SET {set_clause}\n"
            f"WHEN NOT MATCHED THEN INSERT ({', '.join(quote_ident(c) for c in ins_cols)}) "
            f"VALUES ({', '.join(ins_vals)})"
        )

    def _insert_audit(self, rows: list[dict[str, Any]]) -> None:
        cols = ("audit_id", "project_code", "table_name", "record_key", "action", "before_json",
                "after_json", "changed_by", "changed_at", "source")
        fq = self.n.fq_table("meta", "config_audit")
        for start in range(0, len(rows), self.CHUNK):
            values = ",\n".join(
                "(" + ", ".join(sql_literal(r.get(c)) for c in cols) + ")" for r in rows[start:start + self.CHUNK]
            )
            self.x.execute(f"INSERT INTO {fq} ({', '.join(quote_ident(c) for c in cols)}) VALUES\n{values}")

    def set_active(self, kind: str, keys: dict[str, Any], active: bool, source: str = "api") -> None:
        spec = SPECS[kind]
        fq = self.n.fq_table(spec.layer, spec.table)
        where = " AND ".join(f"{quote_ident(k)} = {sql_literal(v)}" for k, v in keys.items())
        self.x.execute(
            f"UPDATE {fq} SET is_active = {sql_literal(active)}, config_version = coalesce(config_version, 0) + 1, "
            f"updated_at = {sql_literal(utcnow())}, updated_by = {sql_literal(self.x.current_user())} WHERE {where}"
        )
        self._insert_audit([{
            "audit_id": new_id(), "project_code": keys.get("project_code"), "table_name": spec.table,
            "record_key": "|".join(str(v) for v in keys.values()), "action": "activate" if active else "deactivate",
            "before_json": None, "after_json": json.dumps({"is_active": active}),
            "changed_by": self.x.current_user(), "changed_at": utcnow(), "source": source,
        }])

    # ------------------------------------------------------------------ reads
    def list(self, kind: str, where: dict[str, Any] | None = None, active_only: bool = False) -> list[BaseModel]:
        spec = SPECS[kind]
        fq = self.n.fq_table(spec.layer, spec.table)
        cols = [c for c in spec.model.model_fields]
        clauses = [f"{quote_ident(k)} = {sql_literal(v)}" for k, v in (where or {}).items()]
        if active_only and "is_active" in cols:
            clauses.append("is_active")
        sql = f"SELECT {', '.join(quote_ident(c) for c in cols)} FROM {fq}"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY " + ", ".join(quote_ident(k) for k in spec.keys)
        return [self._from_row(spec.model, r) for r in self.x.query(sql)]

    def get_project(self, project_code: str) -> ProjectConfig | None:
        rows = self.list("project", {"project_code": project_code})
        return rows[0] if rows else None  # type: ignore[return-value]

    def get_dataset(self, dataset_id: str) -> DatasetConfig:
        rows = self.list("dataset", {"project_code": self.n.project.project_code, "dataset_id": dataset_id})
        if not rows:
            raise KeyError(f"dataset '{dataset_id}' not found in project '{self.n.project.project_code}'")
        return rows[0]  # type: ignore[return-value]

    def get_connection(self, connection_id: str) -> ConnectionConfig:
        rows = self.list("connection", {"project_code": self.n.project.project_code, "connection_id": connection_id})
        if not rows:
            raise KeyError(f"connection '{connection_id}' not found")
        return rows[0]  # type: ignore[return-value]

    # ------------------------------------------------------------------ bundles (config-as-code)
    def import_bundle(self, bundle: ProjectBundle, source: str = "yaml") -> dict[str, UpsertResult]:
        if bundle.project.project_code != self.n.project.project_code:
            raise ValueError(
                f"bundle is for project '{bundle.project.project_code}', repository is for "
                f"'{self.n.project.project_code}'"
            )
        results = {"project": self.upsert("project", [bundle.project], source)}
        for attr, kind in BUNDLE_ORDER:
            results[kind] = self.upsert(kind, getattr(bundle, attr), source)
        return results

    def export_bundle(self) -> ProjectBundle:
        code = self.n.project.project_code
        project = self.get_project(code)
        if project is None:
            raise KeyError(f"project '{code}' not found")
        data: dict[str, Any] = {"project": project}
        for attr, kind in BUNDLE_ORDER:
            data[attr] = self.list(kind, {"project_code": code})
        return ProjectBundle(**data)


def load_bundle_yaml(text: str) -> ProjectBundle:
    return ProjectBundle(**yaml.safe_load(text))


def dump_bundle_yaml(bundle: ProjectBundle) -> str:
    """YAML without defaults or the repeated project_code, so files stay short and reviewable."""
    data = bundle.model_dump(mode="json", exclude_defaults=True)
    for key in ("source_systems", "connections", "source_system_overrides", "load_groups",
                "datasets", "dataset_columns", "dq_rules"):
        for row in data.get(key, []):
            row.pop("project_code", None)
    data["project"] = bundle.project.model_dump(mode="json", exclude_defaults=True)
    data["project"]["project_code"] = bundle.project.project_code
    return yaml.safe_dump(data, sort_keys=False, allow_unicode=True)


def _norm(v: Any) -> Any:
    if isinstance(v, str):
        s = v.strip()
        if s[:1] in "[{":
            try:
                return _norm(json.loads(s))
            except json.JSONDecodeError:
                return v
        if s.lower() in ("true", "false"):
            return s.lower() == "true"
        try:
            return float(s) if any(ch in s for ch in ".eE") else int(s)
        except ValueError:
            return v
    if isinstance(v, bool) or v is None:
        return v
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, (list, tuple)):
        return [_norm(i) for i in v]
    if isinstance(v, dict):
        return {k: _norm(i) for k, i in sorted(v.items())}
    return v


def _same(before: dict[str, Any], after: dict[str, Any], cols: Iterable[str]) -> bool:
    """Compare stored and incoming values tolerantly (warehouse returns everything as text)."""
    for c in cols:
        a, b = _norm(before.get(c)), _norm(after.get(c))
        if isinstance(a, int) and not isinstance(a, bool):
            a = float(a)
        if isinstance(b, int) and not isinstance(b, bool):
            b = float(b)
        if a != b:
            return False
    return True
