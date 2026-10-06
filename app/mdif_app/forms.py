"""What the Connections page asks for, per connector type, and how answers become a ConnectionConfig.

Secret values typed into the form go straight to the project's secret scope under
<connection_id>_<logical name>; the control table only ever stores those key names.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from mdif.config.enums import AuthType, ConnectorType
from mdif.config.models import ConnectionConfig


@dataclass(frozen=True)
class Field:
    name: str
    label: str
    kind: str = "text"              # text | int | bool | select
    default: Any = None
    help: str | None = None
    options: tuple[str, ...] = ()
    required: bool = False


@dataclass(frozen=True)
class ConnectorForm:
    connector_type: ConnectorType
    title: str
    description: str
    auth_type: AuthType
    fields: tuple[Field, ...]
    secrets: tuple[Field, ...] = ()
    option_fields: tuple[Field, ...] = ()
    available: bool = True          # False: config can be saved, loads arrive in a later release
    notes: tuple[str, ...] = field(default_factory=tuple)


_DB = (
    Field("host", "Server host", required=True, help="e.g. myserver.database.windows.net"),
    Field("port", "Port", "int"),
    Field("database", "Database", required=True),
)
_USERPASS = (Field("user", "User name", required=True), Field("password", "Password", "password", required=True))

FORMS: dict[ConnectorType, ConnectorForm] = {
    ConnectorType.SQLSERVER: ConnectorForm(
        ConnectorType.SQLSERVER, "SQL Server / Azure SQL", "Tables and views through the bundled sqlserver connector.",
        AuthType.USER_PASSWORD, _DB, _USERPASS,
        (Field("encrypt", "Encrypt connection", "bool", True),
         Field("trustServerCertificate", "Trust server certificate", "bool", False),
         Field("loginTimeout", "Login timeout (s)", "int", 30)),
        notes=("Azure SQL: add a firewall rule for the IP shown in a failed test's message.",)),
    ConnectorType.POSTGRESQL: ConnectorForm(
        ConnectorType.POSTGRESQL, "PostgreSQL", "Postgres 10+ (Neon, Supabase, RDS, Azure, self-hosted).",
        AuthType.USER_PASSWORD, _DB, _USERPASS,
        (Field("sslmode", "SSL mode", "select", "require", options=("require", "prefer", "disable")),)),
    ConnectorType.LAKEBASE: ConnectorForm(
        ConnectorType.LAKEBASE, "Lakebase (Databricks Postgres)", "Postgres inside Databricks; no egress needed.",
        AuthType.USER_PASSWORD, _DB, _USERPASS,
        (Field("sslmode", "SSL mode", "select", "require", options=("require", "prefer")),)),
    ConnectorType.MYSQL: ConnectorForm(
        ConnectorType.MYSQL, "MySQL / MariaDB", "MySQL 5.7+ and MariaDB.", AuthType.USER_PASSWORD, _DB, _USERPASS),
    ConnectorType.UC_TABLE: ConnectorForm(
        ConnectorType.UC_TABLE, "Unity Catalog tables", "Tables and views in another catalog or schema of this "
        "workspace: shared data, Delta Sharing, foreign catalogs, or the built-in demo ERP source.",
        AuthType.NONE, (Field("database", "Source catalog", required=True, help="e.g. workspace"),), (),
        notes=("Datasets name the schema and table; source queries may use ${catalog}.",)),
    ConnectorType.FILES: ConnectorForm(
        ConnectorType.FILES, "File drops", "CSV, JSON, Parquet, Avro, ORC, text or XML files in the landing Volume.",
        AuthType.NONE, (), (),
        notes=("Each dataset reads landing/raw/<source system>/<object>/incoming/.",)),
    ConnectorType.EVENTHUBS: ConnectorForm(
        ConnectorType.EVENTHUBS, "Azure Event Hubs", "Streams through the Kafka endpoint (Standard tier or higher).",
        AuthType.CONNECTION_STRING,
        (Field("host", "Namespace host", required=True, help="mynamespace.servicebus.windows.net"),),
        (Field("connection_string", "Connection string", "password", required=True,
               help="Shared access policy → Connection string–primary key"),),
        available=False, notes=("Saved now; stream loads arrive with the streaming connector.",)),
}


def secret_key_name(connection_id: str, logical: str) -> str:
    return f"{connection_id}_{logical}"


def build_connection(project_code: str, connection_id: str, connector_type: ConnectorType, values: dict[str, Any],
                     options: dict[str, Any], display_name: str | None = None,
                     secret_scope: str | None = None) -> ConnectionConfig:
    form = FORMS[connector_type]
    data: dict[str, Any] = {
        "project_code": project_code, "connection_id": connection_id, "connector_type": connector_type,
        "display_name": display_name or None, "auth_type": form.auth_type,
        "secret_keys": {f.name: secret_key_name(connection_id, f.name) for f in form.secrets},
        "options": {k: v for k, v in options.items() if v not in (None, "")}, "secret_scope": secret_scope,
    }
    for f in form.fields:
        v = values.get(f.name)
        if f.kind == "int" and v not in (None, ""):
            v = int(v)
        data[f.name] = v if v not in ("",) else None
    return ConnectionConfig(**data)
