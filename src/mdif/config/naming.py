"""Resolves every physical name from ProjectConfig. Nothing else in mdif builds a name by hand.

Schemas per project (with schema_prefix 'demo' they become demo_meta, demo_logs, ...):
    meta        metadata: project, source systems, connections, load groups, datasets, config audit,
                migration history; Volumes `framework` (wheel, YAML, ops output) and `checkpoints`
    logs        run logs and state: batches, executions, watermarks, schema changes, connection tests, views
    landing     one Delta table per dataset with every raw extract; Volume `raw` for file drops
    bronze      one Delta table per dataset (audited, drift-handled)
    dq          rule library, rule mappings, DQX checks table, DQ run log, results, failure samples
    quarantine  rows that failed error rules (quarantine mode)
    silver      rows that passed (or all rows, flagged)
"""

from __future__ import annotations

from dataclasses import dataclass

from mdif.config.models import DatasetConfig, ProjectConfig
from mdif.utils.sql import qualify

LAYERS = ("meta", "logs", "landing", "bronze", "dq", "quarantine", "silver")

# Volumes the bootstrap creates: (layer, volume_name, purpose)
VOLUMES = (
    ("meta", "framework", "framework wheel, project YAML, connection-ops output"),
    ("meta", "checkpoints", "streaming checkpoints and Auto Loader schema locations"),
    ("landing", "raw", "file drops: <source system>/<object>/incoming/"),
)

DQX_CHECKS_TABLE = "dqx_checks"


@dataclass(frozen=True)
class Naming:
    project: ProjectConfig

    @property
    def catalog(self) -> str:
        return self.project.resolved_catalog

    def schema(self, layer: str) -> str:
        if layer not in LAYERS:
            raise ValueError(f"unknown layer '{layer}'; expected one of {LAYERS}")
        prefix = self.project.schema_prefix
        return f"{prefix}_{layer}" if prefix else layer

    def fq_schema(self, layer: str) -> str:
        return qualify(self.catalog, self.schema(layer))

    def fq_table(self, layer: str, table: str) -> str:
        return qualify(self.catalog, self.schema(layer), table)

    def dotted(self, layer: str, table: str) -> str:
        """Unquoted catalog.schema.table, for APIs that take a plain table name (DQX storage config)."""
        return f"{self.catalog}.{self.schema(layer)}.{table}"

    def template_vars(self) -> dict[str, str]:
        """Variables for migration templates: ${catalog}, ${meta}, ${logs}, ... (all quoted)."""
        out = {"catalog": qualify(self.catalog), "project_code": self.project.project_code}
        out.update({layer: self.fq_schema(layer) for layer in LAYERS})
        return out

    # ----- volumes and paths -------------------------------------------------------------
    def volume_path(self, layer: str, volume: str) -> str:
        return f"/Volumes/{self.catalog}/{self.schema(layer)}/{volume}"

    @property
    def framework_volume(self) -> str:
        return self.volume_path("meta", "framework")

    @property
    def checkpoint_root(self) -> str:
        return self.volume_path("meta", "checkpoints")

    @property
    def landing_root(self) -> str:
        return self.volume_path("landing", "raw")

    @property
    def dqx_checks_table(self) -> str:
        return self.dotted("dq", DQX_CHECKS_TABLE)

    # ----- dataset objects -----------------------------------------------------------------
    def landing_table(self, ds: DatasetConfig) -> str:
        return self.fq_table("landing", ds.target_table)

    def bronze_table(self, ds: DatasetConfig) -> str:
        return self.fq_table("bronze", ds.target_table)

    def silver_table(self, ds: DatasetConfig) -> str:
        return self.fq_table("silver", ds.target_table)

    def quarantine_table(self, ds: DatasetConfig) -> str:
        return self.fq_table("quarantine", f"{ds.target_table}_quarantine")

    def landing_dataset_root(self, ds: DatasetConfig) -> str:
        obj = ds.target_table.removeprefix(f"{ds.source_system_code}_")
        return f"{self.landing_root}/{ds.source_system_code}/{obj}"

    def landing_slice_path(self, ds: DatasetConfig, run_date: str, execution_id: str) -> str:
        """Volume path for landing_format=parquet|json: {source}/{object}/{yyyy}/{MM}/{dd}/{execution_id}."""
        yyyy, mm, dd = run_date.split("-")
        return f"{self.landing_dataset_root(ds)}/{yyyy}/{mm}/{dd}/{execution_id}"

    def landing_incoming_path(self, ds: DatasetConfig) -> str:
        """Where users and upstream systems drop files for file datasets."""
        return f"{self.landing_dataset_root(ds)}/incoming"

    def checkpoint_path(self, ds: DatasetConfig, stage: str) -> str:
        return f"{self.checkpoint_root}/{ds.dataset_id}/{stage}"
