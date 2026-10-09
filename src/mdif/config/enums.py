"""Closed value sets. Stored as their string values in control and log tables."""

from __future__ import annotations

from enum import Enum


class StrEnum(str, Enum):
    def __str__(self) -> str:  # so f-strings and SQL rendering use the value
        return self.value


class ConnectorType(StrEnum):
    SQLSERVER = "sqlserver"
    POSTGRESQL = "postgresql"
    MYSQL = "mysql"
    ORACLE_JDBC = "oracle_jdbc"       # UC JDBC connection + driver JAR in a Volume
    LAKEBASE = "lakebase"             # Databricks Postgres, read through the postgresql connector
    UC_TABLE = "uc_table"             # Unity Catalog tables/views (other catalogs, Delta Sharing, demo source)
    REST = "rest"
    ODATA = "odata"
    FILES = "files"                   # Auto Loader over the landing Volume or cloud storage
    EVENTHUBS = "eventhubs"           # Azure Event Hubs through its Kafka endpoint
    KAFKA = "kafka"


JDBC_CONNECTORS = {
    ConnectorType.SQLSERVER,
    ConnectorType.POSTGRESQL,
    ConnectorType.MYSQL,
    ConnectorType.ORACLE_JDBC,
    ConnectorType.LAKEBASE,
}
STREAM_CONNECTORS = {ConnectorType.EVENTHUBS, ConnectorType.KAFKA}
# connectors that read named tables with an optional SQL source_query
TABLE_CONNECTORS = JDBC_CONNECTORS | {ConnectorType.UC_TABLE}


class AuthType(StrEnum):
    NONE = "none"
    USER_PASSWORD = "user_password"
    CONNECTION_STRING = "connection_string"   # Event Hubs SAS connection string
    BEARER = "bearer"
    API_KEY = "api_key"
    OAUTH2_CLIENT_CREDENTIALS = "oauth2_client_credentials"
    UC_CONNECTION = "uc_connection"           # credentials live in a Unity Catalog connection


class LoadType(StrEnum):
    FULL = "FULL"
    INCREMENTAL = "INCREMENTAL"
    STREAM = "STREAM"


class WriteMode(StrEnum):
    OVERWRITE = "overwrite"
    APPEND = "append"
    MERGE = "merge"
    REPLACE_PARTITION = "replace_partition"


class SilverLoadType(StrEnum):
    """How DQ-passed rows land in silver.<table>. Empty on a dataset = follow the Bronze write mode."""
    APPEND = "append"
    OVERWRITE = "overwrite"
    SCD1 = "scd1"        # upsert on silver keys, latest version only
    SCD2 = "scd2"        # keep history: _valid_from, _valid_to, _is_current


class MaskRule(StrEnum):
    """dataset_column.mask_rule, applied on the way to Silver (and quarantine)."""
    HASH = "hash"        # SHA-256 of the value as text
    REDACT = "redact"    # constant '***'
    NULL = "null"        # NULL of the column's type
    LAST4 = "last4"      # keep the last 4 characters, star the rest


class WatermarkType(StrEnum):
    TIMESTAMP = "timestamp"
    DATE = "date"
    INTEGER = "integer"
    ROWVERSION = "rowversion"   # SQL Server rowversion / timestamp column, compared as BIGINT


class SchemaDriftAction(StrEnum):
    WARN = "WARN"        # log the change, write with mergeSchema (MOHESR default)
    EVOLVE = "EVOLVE"    # same as WARN, plus allow type widening via overwriteSchema on FULL
    FAIL = "FAIL"        # stop the dataset with category SCHEMA
    IGNORE = "IGNORE"    # drop new columns, keep the table as is


class LandingFormat(StrEnum):
    DELTA = "delta"      # default: one landing Delta table per dataset in the landing schema
    PARQUET = "parquet"  # files in the landing Volume, one folder per execution
    JSON = "json"


class DQMode(StrEnum):
    QUARANTINE = "quarantine"
    FLAG = "flag"
    OFF = "off"


class DQFailurePolicy(StrEnum):
    FAIL_OPEN = "fail_open"      # DQ engine error -> pass the batch on unchecked, log status ENGINE_ERROR
    FAIL_CLOSED = "fail_closed"  # DQ engine error or threshold breach -> nothing written to Silver


class Criticality(StrEnum):
    ERROR = "error"
    WARN = "warn"


class ExecutionStatus(StrEnum):
    RUNNING = "Running"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    SKIPPED = "Skipped"
    FAILED_DQ = "Failed_DQ"


FINAL_EXECUTION_STATUSES = {
    ExecutionStatus.SUCCEEDED,
    ExecutionStatus.FAILED,
    ExecutionStatus.SKIPPED,
    ExecutionStatus.FAILED_DQ,
}


class BatchStatus(StrEnum):
    RUNNING = "Running"
    SUCCEEDED = "Succeeded"
    PARTIAL_FAILURE = "PartialFailure"
    FAILED = "Failed"


class LoadMode(StrEnum):
    INCREMENTAL = "incremental"   # honour each dataset's configured load type
    FULL = "full"                 # force FULL for every dataset in scope
    RELOAD = "reload"             # re-read a window; never moves the watermark
    RETRY = "retry"               # only datasets whose latest attempt failed with a retryable category


class ErrorCategory(StrEnum):
    SCHEMA = "SCHEMA"
    AUTH = "AUTH"
    NETWORK = "NETWORK"
    TIMEOUT = "TIMEOUT"
    TRANSIENT = "TRANSIENT"
    DATA_QUALITY = "DATA_QUALITY"
    CONFIG = "CONFIG"
    UNKNOWN = "UNKNOWN"


# MOHESR retried everything except SCHEMA, AUTH and DATA_QUALITY. CONFIG is new: a bad metadata
# row fails the same way every time. NETWORK is retryable because Free Edition egress and
# cloud firewalls are often briefly flaky; a hard block exhausts max_retries quickly.
RETRYABLE_CATEGORIES = {
    ErrorCategory.NETWORK,
    ErrorCategory.TIMEOUT,
    ErrorCategory.TRANSIENT,
    ErrorCategory.UNKNOWN,
}
