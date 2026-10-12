"""Config models: the single contract for control-table rows, project YAML and UI forms.

Field names match column names in the ctl.* tables one-to-one, so a row round-trips
through `model_dump()` and `Model(**row)` without a mapping layer.
"""

from __future__ import annotations

import re
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from mdif.config.enums import (
    JDBC_CONNECTORS,
    STREAM_CONNECTORS,
    TABLE_CONNECTORS,
    AuthType,
    ConnectorType,
    DQFailurePolicy,
    DQMode,
    LandingFormat,
    LoadType,
    MaskRule,
    SchemaDriftAction,
    SilverLoadType,
    WatermarkType,
    WriteMode,
)
from mdif.dq.models import RuleMapping

SLUG = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
PROJECT_SLUG = re.compile(r"^[a-z][a-z0-9_]{1,29}$")


def _slug(value: str, field: str, pattern: re.Pattern[str] = SLUG) -> str:
    if not pattern.match(value or ""):
        raise ValueError(
            f"{field} '{value}' must be lower-case letters, digits and underscores, starting with a letter"
        )
    return value


def to_slug(text: str) -> str:
    """Turn any source name (schema.table, 'Sales Order', dbo.[Order Lines]) into a table-safe slug."""
    s = re.sub(r"[^a-z0-9]+", "_", str(text).strip().lower()).strip("_")
    if not s:
        raise ValueError(f"cannot build a slug from '{text}'")
    return s if s[0].isalpha() else f"t_{s}"


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", use_enum_values=False, validate_assignment=True)


class ProjectConfig(_Model):
    project_code: str
    domain_code: str = "default"
    env: str = "dev"
    catalog: str | None = None              # default <project_code>_<env>
    schema_prefix: str | None = None        # set when sharing one catalog (Free Edition 'workspace')
    create_catalog: bool = False            # Free Edition: confirm in the spike before turning on
    workspace_folder: str = "/Workspace/Shared/mdif"
    default_secret_scope: str | None = None  # default mdif_<project_code>
    default_dq_mode: DQMode = DQMode.QUARANTINE
    owner: str | None = None
    description: str | None = None
    is_active: bool = True

    @field_validator("project_code")
    @classmethod
    def _v_code(cls, v: str) -> str:
        return _slug(v, "project_code", PROJECT_SLUG)

    @field_validator("env", "domain_code")
    @classmethod
    def _v_env(cls, v: str, info) -> str:
        return _slug(v, info.field_name)

    @field_validator("schema_prefix")
    @classmethod
    def _v_prefix(cls, v: str | None) -> str | None:
        return None if v in (None, "") else _slug(v, "schema_prefix")

    @property
    def resolved_catalog(self) -> str:
        return self.catalog or f"{self.project_code}_{self.env}"

    @property
    def resolved_secret_scope(self) -> str:
        return self.default_secret_scope or f"mdif_{self.project_code}"


class SourceSystem(_Model):
    project_code: str
    source_system_code: str
    name: str
    owner: str | None = None
    criticality: str | None = None
    description: str | None = None
    is_active: bool = True

    @field_validator("source_system_code")
    @classmethod
    def _v_code(cls, v: str) -> str:
        return _slug(v, "source_system_code")


class ConnectionConfig(_Model):
    project_code: str
    connection_id: str
    connector_type: ConnectorType
    display_name: str | None = None
    host: str | None = None                  # DB host, Event Hubs namespace FQDN, API base URL, or Volume path
    port: int | None = None
    database: str | None = None
    auth_type: AuthType = AuthType.USER_PASSWORD
    secret_scope: str | None = None          # default: project's scope
    secret_keys: dict[str, str] = Field(default_factory=dict)  # logical name -> secret key, e.g. {"user": "sql_user"}
    uc_connection_name: str | None = None
    options: dict[str, Any] = Field(default_factory=dict)      # connector-specific (encrypt, ssl, timeouts)
    is_dynamic_database: bool = False        # MOHESR CHEDS semester databases
    database_name_pattern: str | None = None  # SQL LIKE pattern used to resolve the current database
    is_active: bool = True

    @field_validator("connection_id")
    @classmethod
    def _v_id(cls, v: str) -> str:
        return _slug(v, "connection_id")

    @model_validator(mode="after")
    def _v_shape(self) -> ConnectionConfig:
        ct = self.connector_type
        if ct in JDBC_CONNECTORS and self.auth_type != AuthType.UC_CONNECTION and not self.host:
            raise ValueError(f"{ct} connection '{self.connection_id}' needs host")
        if ct == ConnectorType.UC_TABLE:
            if not self.database:
                raise ValueError(f"uc_table connection '{self.connection_id}' needs database = the source catalog")
            object.__setattr__(self, "auth_type", AuthType.NONE)
        if ct == ConnectorType.ORACLE_JDBC and self.auth_type != AuthType.UC_CONNECTION:
            raise ValueError("oracle_jdbc runs only through a UC JDBC connection on serverless; set auth_type=uc_connection")
        if self.auth_type == AuthType.UC_CONNECTION and not self.uc_connection_name:
            raise ValueError(f"connection '{self.connection_id}' uses uc_connection but uc_connection_name is empty")
        if ct == ConnectorType.EVENTHUBS:
            if not self.host or not self.host.endswith(".servicebus.windows.net"):
                raise ValueError("eventhubs host must be the namespace FQDN, e.g. myns.servicebus.windows.net")
            if self.auth_type != AuthType.CONNECTION_STRING:
                raise ValueError("eventhubs supports auth_type=connection_string in v1")
        required = {
            AuthType.USER_PASSWORD: {"user", "password"},
            AuthType.CONNECTION_STRING: {"connection_string"},
            AuthType.BEARER: {"token"},
            AuthType.API_KEY: {"api_key"},
            AuthType.OAUTH2_CLIENT_CREDENTIALS: {"client_id", "client_secret"},
        }.get(self.auth_type, set())
        missing = required - set(self.secret_keys)
        if missing:
            raise ValueError(
                f"connection '{self.connection_id}' auth_type={self.auth_type} needs secret_keys for {sorted(missing)}"
            )
        if self.is_dynamic_database and not self.database_name_pattern:
            raise ValueError("is_dynamic_database requires database_name_pattern")
        if self.port is None:
            default_ports = {
                ConnectorType.SQLSERVER: 1433,
                ConnectorType.POSTGRESQL: 5432,
                ConnectorType.LAKEBASE: 5432,
                ConnectorType.MYSQL: 3306,
                ConnectorType.EVENTHUBS: 9093,
            }
            if ct in default_ports:
                object.__setattr__(self, "port", default_ports[ct])
        return self


class SourceSystemOverride(_Model):
    project_code: str
    connection_id: str
    schema_name: str
    source_system_code: str


ADHOC_GROUP = "adhoc"   # batch_run.load_group_code of on-demand loads (engine.orchestration.batch_start)


class LoadGroup(_Model):
    project_code: str
    load_group_code: str
    description: str | None = None
    cron: str | None = None                  # Quartz cron, as Lakeflow Jobs expects
    timezone: str = "UTC"
    max_concurrency: int = Field(default=4, ge=1, le=100)
    stop_on_error: bool = False
    is_active: bool = True

    @field_validator("load_group_code")
    @classmethod
    def _v_code(cls, v: str) -> str:
        v = _slug(v, "load_group_code")
        if v == ADHOC_GROUP:
            raise ValueError(f"load_group_code '{ADHOC_GROUP}' is reserved for on-demand loads")
        return v


class DatasetConfig(_Model):
    # identity
    project_code: str
    dataset_id: str
    source_system_code: str
    connection_id: str
    load_group_code: str = "default"
    tags: list[str] = Field(default_factory=list)
    description: str | None = None
    # source
    source_schema: str | None = None         # DB schema; None for APIs, files, streams
    source_object: str                       # table, endpoint path, file folder, or event hub / topic
    source_query: str | None = None          # optional SELECT override (JDBC only)
    connector_options: dict[str, Any] = Field(default_factory=dict)
    # load behaviour
    load_type: LoadType = LoadType.FULL
    write_mode: WriteMode | None = None      # derived from load_type when empty
    primary_keys: list[str] = Field(default_factory=list)
    watermark_column: str | None = None
    watermark_column_secondary: str | None = None
    watermark_type: WatermarkType | None = None
    initial_watermark: str | None = None
    lookback_minutes: int = Field(default=0, ge=0)
    force_full_load: bool = False
    detect_deletes: bool = False
    partition_key: str | None = None         # replace_partition key when not a dynamic database
    # parallel JDBC read
    partition_column: str | None = None
    num_partitions: int | None = Field(default=None, ge=1, le=256)
    lower_bound: str | None = None
    upper_bound: str | None = None
    fetch_size: int | None = Field(default=None, ge=1)
    # landing + target
    landing_format: LandingFormat | None = None   # delta (landing table, default) | parquet | json (Volume files)
    landing_retention_days: int = Field(default=30, ge=1)
    target_table: str | None = None          # derived: <source_system>_<schema>_<object>
    cluster_by: list[str] = Field(default_factory=list)
    schema_drift_action: SchemaDriftAction = SchemaDriftAction.WARN
    expected_column_count: int | None = Field(default=None, ge=1)
    # silver
    silver_load_type: SilverLoadType | None = None   # empty: follow the Bronze write mode
    silver_keys: list[str] = Field(default_factory=list)   # default: primary_keys (after dataset_column renames)
    scd2_track_columns: list[str] = Field(default_factory=list)   # scd2 change detection; empty = all columns
    # operations
    load_sequence: int = 100
    priority: int = Field(default=3, ge=1, le=5)   # 1 = most urgent (MOHESR P1..P5)
    max_retries: int = Field(default=3, ge=0, le=10)
    retry_interval_sec: int = Field(default=60, ge=0)
    timeout_sec: int = Field(default=3600, ge=60)
    sla_minutes: int | None = Field(default=None, ge=1)
    alert_on_failure: bool = False
    # data quality
    dq_enabled: bool = True
    dq_mode: DQMode | None = None            # default: project's default_dq_mode
    dq_failure_policy: DQFailurePolicy = DQFailurePolicy.FAIL_OPEN
    dq_error_threshold_pct: float | None = Field(default=None, ge=0, le=100)
    is_active: bool = True

    @field_validator("dataset_id")
    @classmethod
    def _v_id(cls, v: str) -> str:
        return _slug(v, "dataset_id")

    @field_validator("target_table")
    @classmethod
    def _v_target(cls, v: str | None) -> str | None:
        return None if v in (None, "") else _slug(v, "target_table")

    @model_validator(mode="after")
    def _v_rules(self) -> DatasetConfig:
        lt = self.load_type
        if lt == LoadType.INCREMENTAL:
            if not self.watermark_column:
                raise ValueError(f"dataset '{self.dataset_id}': INCREMENTAL needs watermark_column")
            if self.watermark_type is None:
                object.__setattr__(self, "watermark_type", WatermarkType.TIMESTAMP)
        if self.write_mode is None:
            derived = {
                LoadType.FULL: WriteMode.OVERWRITE,
                LoadType.INCREMENTAL: WriteMode.MERGE if self.primary_keys else WriteMode.APPEND,
                LoadType.STREAM: WriteMode.APPEND,
            }[lt]
            object.__setattr__(self, "write_mode", derived)
        if self.write_mode == WriteMode.MERGE and not self.primary_keys:
            raise ValueError(f"dataset '{self.dataset_id}': write_mode=merge needs primary_keys")
        if lt == LoadType.STREAM and self.write_mode != WriteMode.APPEND:
            raise ValueError(f"dataset '{self.dataset_id}': STREAM datasets write with append")
        if self.detect_deletes and not self.primary_keys:
            raise ValueError(f"dataset '{self.dataset_id}': detect_deletes needs primary_keys")
        if self.num_partitions and not (self.partition_column and self.lower_bound and self.upper_bound):
            raise ValueError(
                f"dataset '{self.dataset_id}': num_partitions needs partition_column, lower_bound and upper_bound"
            )
        if self.silver_load_type in (SilverLoadType.SCD1, SilverLoadType.SCD2) \
                and not (self.silver_keys or self.primary_keys):
            raise ValueError(f"dataset '{self.dataset_id}': silver_load_type={self.silver_load_type} "
                             f"needs silver_keys or primary_keys")
        if self.scd2_track_columns and self.silver_load_type != SilverLoadType.SCD2:
            raise ValueError(f"dataset '{self.dataset_id}': scd2_track_columns needs silver_load_type=scd2")
        if self.landing_format is None:   # landing tables in the landing schema, for every source type
            object.__setattr__(self, "landing_format", LandingFormat.DELTA)
        if self.target_table is None:
            parts = [self.source_system_code, self.source_schema, self.source_object]
            object.__setattr__(self, "target_table", to_slug("_".join(p for p in parts if p)))
        return self

    def effective_dq_mode(self, project: ProjectConfig) -> DQMode:
        if not self.dq_enabled:
            return DQMode.OFF
        return self.dq_mode or project.default_dq_mode

    def silver_write_mode(self, bronze_write_mode: WriteMode) -> WriteMode | SilverLoadType:
        """What the Silver write does: an explicit silver_load_type, else the Bronze write mode of this run."""
        if self.silver_load_type is None:
            return bronze_write_mode
        return {SilverLoadType.APPEND: WriteMode.APPEND, SilverLoadType.OVERWRITE: WriteMode.OVERWRITE,
                SilverLoadType.SCD1: WriteMode.MERGE, SilverLoadType.SCD2: SilverLoadType.SCD2}[self.silver_load_type]

    def resolved_silver_keys(self, renames: dict[str, str] | None = None) -> list[str]:
        """silver_keys as given, else primary_keys mapped through dataset_column renames."""
        if self.silver_keys:
            return list(self.silver_keys)
        return [(renames or {}).get(k, k) for k in self.primary_keys]


_CAST_TYPE = re.compile(r"^[a-z]+( *\( *\d+( *, *\d+)? *\))?$", re.I)


class DatasetColumn(_Model):
    project_code: str
    dataset_id: str
    source_column: str
    target_column: str | None = None
    cast_type: str | None = None             # Spark type, applied with try_cast: int, date, decimal(18,2), ...
    is_primary_key: bool = False
    is_pii: bool = False                     # informational; set mask_rule to mask the value
    mask_rule: MaskRule | None = None
    ordinal: int | None = None

    @field_validator("target_column", "cast_type", "mask_rule", mode="before")
    @classmethod
    def _v_blank(cls, v: Any) -> Any:
        return None if v == "" else v

    @field_validator("cast_type")
    @classmethod
    def _v_cast(cls, v: str | None) -> str | None:
        if v is not None and not _CAST_TYPE.match(v.strip()):
            raise ValueError(f"cast_type '{v}' is not a simple Spark type such as int, date or decimal(18,2)")
        return None if v is None else v.strip()


class ProjectBundle(_Model):
    """A whole project as one YAML document (config-as-code). Cross-references are checked here."""

    project: ProjectConfig
    source_systems: list[SourceSystem] = Field(default_factory=list)
    connections: list[ConnectionConfig] = Field(default_factory=list)
    source_system_overrides: list[SourceSystemOverride] = Field(default_factory=list)
    load_groups: list[LoadGroup] = Field(default_factory=list)
    datasets: list[DatasetConfig] = Field(default_factory=list)
    dataset_columns: list[DatasetColumn] = Field(default_factory=list)
    dq_rules: list[RuleMapping] = Field(default_factory=list)

    @model_validator(mode="before")
    @classmethod
    def _inject_project_code(cls, data: Any) -> Any:
        """Let YAML omit project_code on child rows; it is taken from project."""
        if isinstance(data, dict) and isinstance(data.get("project"), dict):
            code = data["project"].get("project_code")
            for key in ("source_systems", "connections", "source_system_overrides", "load_groups",
                        "datasets", "dataset_columns", "dq_rules"):
                for row in data.get(key) or []:
                    if isinstance(row, dict):
                        row.setdefault("project_code", code)
        return data

    @model_validator(mode="after")
    def _v_refs(self) -> ProjectBundle:
        code = self.project.project_code
        errors: list[str] = []
        for group in ("source_systems", "connections", "source_system_overrides", "load_groups",
                      "datasets", "dataset_columns", "dq_rules"):
            for row in getattr(self, group):
                if row.project_code != code:
                    errors.append(f"{group}: row has project_code '{row.project_code}', expected '{code}'")

        def dupes(items: list[str]) -> set[str]:
            seen, out = set(), set()
            for i in items:
                (out if i in seen else seen).add(i)
            return out

        for label, ids in (
            ("source_system_code", [s.source_system_code for s in self.source_systems]),
            ("connection_id", [c.connection_id for c in self.connections]),
            ("load_group_code", [g.load_group_code for g in self.load_groups]),
            ("dataset_id", [d.dataset_id for d in self.datasets]),
            ("target_table", [d.target_table for d in self.datasets]),
        ):
            for d in sorted(dupes(ids)):
                errors.append(f"duplicate {label} '{d}'")

        systems = {s.source_system_code for s in self.source_systems}
        conns = {c.connection_id: c for c in self.connections}
        groups = {g.load_group_code for g in self.load_groups} | {"default"}
        datasets = {d.dataset_id for d in self.datasets}
        for d in self.datasets:
            if d.source_system_code not in systems:
                errors.append(f"dataset '{d.dataset_id}': unknown source_system_code '{d.source_system_code}'")
            conn = conns.get(d.connection_id)
            if conn is None:
                errors.append(f"dataset '{d.dataset_id}': unknown connection_id '{d.connection_id}'")
            else:
                is_stream_conn = conn.connector_type in STREAM_CONNECTORS
                if is_stream_conn != (d.load_type == LoadType.STREAM):
                    errors.append(
                        f"dataset '{d.dataset_id}': load_type {d.load_type} does not fit "
                        f"{conn.connector_type} connection '{conn.connection_id}'"
                    )
                if d.source_query and conn.connector_type not in TABLE_CONNECTORS:
                    errors.append(f"dataset '{d.dataset_id}': source_query is only valid for database or table connections")
                if d.write_mode == WriteMode.REPLACE_PARTITION and not (conn.is_dynamic_database or d.partition_key):
                    errors.append(
                        f"dataset '{d.dataset_id}': replace_partition needs a dynamic-database connection or partition_key"
                    )
            if d.load_group_code not in groups:
                errors.append(f"dataset '{d.dataset_id}': unknown load_group_code '{d.load_group_code}'")
        for o in self.source_system_overrides:
            if o.connection_id not in conns:
                errors.append(f"override: unknown connection_id '{o.connection_id}'")
            if o.source_system_code not in systems:
                errors.append(f"override: unknown source_system_code '{o.source_system_code}'")
        targets: dict[str, list[str]] = {}
        for c in self.dataset_columns:
            if c.dataset_id not in datasets:
                errors.append(f"dataset_column: unknown dataset_id '{c.dataset_id}'")
            targets.setdefault(c.dataset_id, []).append((c.target_column or c.source_column).lower())
        for did, names in sorted(targets.items()):
            for d in sorted(dupes(names)):
                errors.append(f"dataset_column: dataset '{did}' maps two columns to '{d}'")
        for r in self.dq_rules:
            if r.dataset_id not in datasets:
                errors.append(f"dq_rule '{r.check_name}': unknown dataset_id '{r.dataset_id}'")
        for d in sorted(dupes([r.mapping_id or "" for r in self.dq_rules])):
            errors.append(f"duplicate dq_rule mapping_id '{d}'")
        if errors:
            raise ValueError("project bundle is invalid:\n  - " + "\n  - ".join(errors))
        return self
