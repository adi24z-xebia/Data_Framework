"""Control-table access for the app: metadata through MetadataRepository, monitoring through the views.

All SQL goes through the warehouse executor; values come back as text and are typed by pandas/pydantic.
"""

from __future__ import annotations

from typing import Any

import pandas as pd

import mdif
from mdif.config.models import ConnectionConfig, DatasetConfig, LoadGroup, ProjectConfig
from mdif.config.naming import Naming
from mdif.dq.models import RuleDefinition, RuleMapping
from mdif.metadata.executor import SqlExecutor
from mdif.metadata.repository import MetadataRepository, UpsertResult
from mdif.utils.sql import qualify, sql_literal


class Store:
    def __init__(self, executor: SqlExecutor, project: ProjectConfig):
        self.x = executor
        self.project = project
        self.n = Naming(project)
        self.repo = MetadataRepository(executor, self.n, mdif.__version__)

    @property
    def code(self) -> str:
        return self.project.project_code

    def t(self, layer: str, table: str) -> str:
        return self.n.fq_table(layer, table)

    def df(self, sql: str) -> pd.DataFrame:
        return pd.DataFrame(self.x.query(sql))

    # ------------------------------------------------------------------ metadata
    def connections(self) -> list[ConnectionConfig]:
        return self.repo.list("connection", {"project_code": self.code})  # type: ignore[return-value]

    def datasets(self) -> list[DatasetConfig]:
        return self.repo.list("dataset", {"project_code": self.code})  # type: ignore[return-value]

    def load_groups(self) -> list[LoadGroup]:
        return self.repo.list("load_group", {"project_code": self.code})  # type: ignore[return-value]

    def source_systems(self) -> list[Any]:
        return self.repo.list("source_system", {"project_code": self.code})

    def rule_definitions(self) -> list[RuleDefinition]:
        return self.repo.list("rule_definition")  # type: ignore[return-value]

    def rules(self, dataset_id: str | None = None) -> list[RuleMapping]:
        where = {"project_code": self.code, **({"dataset_id": dataset_id} if dataset_id else {})}
        return self.repo.list("rule_mapping", where)  # type: ignore[return-value]

    def save(self, kind: str, models: list[Any]) -> UpsertResult:
        return self.repo.upsert(kind, models, source="ui")

    def set_active(self, kind: str, keys: dict[str, Any], active: bool) -> None:
        self.repo.set_active(kind, {"project_code": self.code, **keys}, active, source="ui")

    def save_rules(self, dataset_id: str, mappings: list[RuleMapping]) -> UpsertResult:
        """Upsert the given rules and deactivate this dataset's rules that are no longer in the list."""
        keep = {m.mapping_id for m in mappings}
        result = self.save("rule_mapping", mappings) if mappings else UpsertResult()
        for old in self.rules(dataset_id):
            if old.mapping_id not in keep and old.is_active:
                self.set_active("rule_mapping", {"mapping_id": old.mapping_id}, False)
        return result

    def table_columns(self, layer: str, table: str) -> list[str]:
        rows = self.x.query(
            f"SELECT column_name FROM {qualify(self.n.catalog)}.information_schema.columns "
            f"WHERE table_schema = {sql_literal(self.n.schema(layer))} AND table_name = {sql_literal(table)} "
            f"ORDER BY ordinal_position")
        return [r["column_name"] for r in rows]

    # ------------------------------------------------------------------ monitoring
    def existing_tables(self) -> set[tuple[str, str]]:
        schemas = ", ".join(sql_literal(self.n.schema(layer)) for layer in ("landing", "bronze", "silver", "quarantine"))
        rows = self.x.query(f"SELECT table_schema, table_name FROM {qualify(self.n.catalog)}.information_schema.tables "
                            f"WHERE table_schema IN ({schemas})")
        return {(r["table_schema"], r["table_name"]) for r in rows}

    LAYER_COLUMNS = ("landing", "bronze", "silver", "quarantine")

    def layer_counts(self) -> pd.DataFrame:
        """Rows per dataset in landing, Bronze, Silver and quarantine (one UNION query over existing tables)."""
        existing = self.existing_tables()
        parts, meta = [], []
        for d in self.datasets():
            for layer, table in (("landing", d.target_table), ("bronze", d.target_table),
                                 ("silver", d.target_table), ("quarantine", f"{d.target_table}_quarantine")):
                if (self.n.schema(layer), table) in existing:
                    parts.append(f"SELECT {sql_literal(d.dataset_id)} AS dataset_id, {sql_literal(layer)} AS layer, "
                                 f"count(*) AS n FROM {self.t(layer, table)}")
            meta.append(d.dataset_id)
        base = pd.DataFrame({"dataset_id": meta})
        if not parts:
            return base.assign(**{c: 0 for c in self.LAYER_COLUMNS})
        long = self.df(" UNION ALL ".join(parts))
        long["n"] = pd.to_numeric(long["n"])
        wide = long.pivot_table(index="dataset_id", columns="layer", values="n", aggfunc="sum").reset_index()
        out = base.merge(wide, on="dataset_id", how="left")
        for c in self.LAYER_COLUMNS:
            out[c] = pd.to_numeric(out[c], errors="coerce").fillna(0).astype(int) if c in out.columns else 0
        return out[["dataset_id", *self.LAYER_COLUMNS]]

    def dqx_checks(self, dataset_id: str) -> pd.DataFrame:
        """The checks DQX last ran for a dataset, straight from DQX's checks table."""
        return self.df(f"SELECT `name`, `criticality`, `check`.`function` AS function, "
                       f"to_json(`check`.arguments) AS arguments, `filter`, to_json(user_metadata) AS user_metadata, "
                       f"created_at, rule_set_fingerprint FROM {self.t('dq', 'dqx_checks')} "
                       f"WHERE run_config_name = {sql_literal(dataset_id)} ORDER BY `name`")

    def batches(self, limit: int = 30) -> pd.DataFrame:
        return self.df(f"SELECT batch_id, load_group_code, load_mode, status, triggered_by, started_at, ended_at, "
                       f"duration_sec, datasets_total, datasets_succeeded, datasets_failed, datasets_failed_dq, "
                       f"datasets_skipped FROM {self.t('logs', 'vw_batch_run_latest')} "
                       f"WHERE project_code = {sql_literal(self.code)} ORDER BY started_at DESC LIMIT {int(limit)}")

    def executions(self, batch_id: str) -> pd.DataFrame:
        return self.df(f"SELECT dataset_id, stage, attempt, status, effective_load_type, write_mode, rows_read, "
                       f"rows_written, rows_updated, watermark_from, watermark_to, duration_sec, error_category, "
                       f"error_message, landing_path, started_at FROM {self.t('logs', 'vw_execution_latest')} "
                       f"WHERE batch_id = {sql_literal(batch_id)} ORDER BY started_at")

    def dq_runs(self, limit: int = 50) -> pd.DataFrame:
        return self.df(f"SELECT dataset_id, dq_mode, status, input_rows, valid_rows, error_rows, warning_rows, "
                       f"error_pct, checks_applied, checks_skipped, skipped_detail, message, ended_at "
                       f"FROM {self.t('dq', 'dq_run_log')} WHERE project_code = {sql_literal(self.code)} "
                       f"ORDER BY ended_at DESC LIMIT {int(limit)}")

    def dq_scorecard(self) -> pd.DataFrame:
        return self.df(f"SELECT run_date, dataset_id, dq_dimension, checks, rows_checked, error_rows, warning_rows, "
                       f"pass_rate FROM {self.t('dq', 'vw_dq_scorecard')} WHERE project_code = {sql_literal(self.code)} "
                       f"ORDER BY run_date DESC, dataset_id, dq_dimension LIMIT 500")

    def check_results(self, dataset_id: str, limit: int = 200) -> pd.DataFrame:
        return self.df(f"SELECT recorded_at, check_name, criticality, dq_dimension, attribute, input_rows, error_rows, "
                       f"warning_rows, pass_rate FROM {self.t('dq', 'check_result')} "
                       f"WHERE project_code = {sql_literal(self.code)} AND dataset_id = {sql_literal(dataset_id)} "
                       f"ORDER BY recorded_at DESC LIMIT {int(limit)}")

    def quarantine_rows(self, ds: DatasetConfig, limit: int = 200) -> pd.DataFrame:
        table = f"{ds.target_table}_quarantine"
        if (self.n.schema("quarantine"), table) not in self.existing_tables():
            return pd.DataFrame()
        return self.df(f"SELECT * EXCEPT (_warnings), transform(_errors, e -> e.name) AS failed_checks "
                       f"FROM {self.t('quarantine', table)} ORDER BY _quarantined_at DESC LIMIT {int(limit)}")

    def watermarks(self) -> pd.DataFrame:
        return self.df(f"SELECT dataset_id, resolved_database, watermark_value, watermark_type, recorded_at "
                       f"FROM {self.t('logs', 'vw_watermark_current')} WHERE project_code = {sql_literal(self.code)} "
                       f"ORDER BY dataset_id")

    def schema_changes(self, limit: int = 100) -> pd.DataFrame:
        return self.df(f"SELECT detected_at, dataset_id, change_type, column_name, old_type, new_type, action_taken "
                       f"FROM {self.t('logs', 'schema_change_log')} WHERE project_code = {sql_literal(self.code)} "
                       f"ORDER BY detected_at DESC LIMIT {int(limit)}")

    def alerts(self) -> pd.DataFrame:
        return self.df(f"SELECT dataset_id, target_table, status, error_category, error_message, ended_at "
                       f"FROM {self.t('logs', 'vw_alerts')} WHERE project_code = {sql_literal(self.code)}")

    def sla_breaches(self) -> pd.DataFrame:
        return self.df(f"SELECT dataset_id, sla_minutes, last_success_at, minutes_since_success "
                       f"FROM {self.t('logs', 'vw_sla_breaches')} WHERE project_code = {sql_literal(self.code)}")

    def connection_tests(self, limit: int = 30) -> pd.DataFrame:
        return self.df(f"SELECT tested_at, connection_id, operation, status, latency_ms, message "
                       f"FROM {self.t('logs', 'connection_test_log')} WHERE project_code = {sql_literal(self.code)} "
                       f"ORDER BY tested_at DESC LIMIT {int(limit)}")

    def audit(self, limit: int = 200) -> pd.DataFrame:
        return self.df(f"SELECT changed_at, changed_by, source, table_name, record_key, action "
                       f"FROM {self.t('meta', 'config_audit')} WHERE project_code = {sql_literal(self.code)} "
                       f"OR project_code IS NULL ORDER BY changed_at DESC LIMIT {int(limit)}")

    def project_exists(self) -> bool:
        try:
            return self.repo.get_project(self.code) is not None
        except Exception:  # noqa: BLE001 - schema/table missing means not deployed
            return False
