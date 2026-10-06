"""Connector contract. Every source type implements BaseConnector; the engine never branches on type.

A connector only *reads*: it returns a DataFrame (batch, or streaming for file/stream sources).
Landing, drift handling, audit columns, writes, watermarks and logging belong to the engine.
"""

from __future__ import annotations

import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, ClassVar

from mdif.config.enums import ConnectorType, LoadType
from mdif.config.models import ConnectionConfig, DatasetConfig, ProjectConfig
from mdif.logging.error_classifier import MdifConfigError

# Column carrying the computed watermark (COALESCE of primary and secondary). The engine takes
# max() of it for the next run and drops it before Bronze.
WATERMARK_COL = "_mdif_watermark"

SecretGetter = Callable[[str, str], str]


def dbutils_secret_getter() -> SecretGetter:
    """Read secrets with dbutils (inside Databricks). Imported lazily so tests run anywhere."""
    from databricks.sdk.runtime import dbutils  # type: ignore

    return lambda scope, key: dbutils.secrets.get(scope, key)


@dataclass(frozen=True)
class ReadRequest:
    dataset: DatasetConfig
    effective_load_type: LoadType
    watermark_from: str | None = None        # exclusive lower bound, lookback already applied
    resolved_database: str | None = None
    reload_from: str | None = None           # reload mode: inclusive window on the watermark column
    reload_to: str | None = None             # reload mode: exclusive upper bound
    landing_incoming_path: str | None = None  # files connector: where drops arrive
    checkpoint_path: str | None = None       # streaming sources


@dataclass
class ReadResult:
    df: Any                                  # pyspark DataFrame (batch or streaming)
    source_query: str | None = None
    has_watermark_column: bool = False
    notes: dict[str, Any] = field(default_factory=dict)


@dataclass
class TestResult:
    ok: bool
    latency_ms: int
    message: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class SourceObject:
    schema: str | None
    name: str
    object_type: str = "TABLE"
    columns: list[dict[str, Any]] = field(default_factory=list)   # [{name, data_type, nullable}]
    primary_keys: list[str] = field(default_factory=list)
    suggested_watermark: str | None = None
    row_estimate: int | None = None


class BaseConnector(ABC):
    connector_type: ClassVar[ConnectorType]
    capabilities: ClassVar[frozenset[str]] = frozenset({"batch"})

    def __init__(self, connection: ConnectionConfig, spark: Any, secrets: SecretGetter,
                 project: ProjectConfig | None = None):
        self.connection = connection
        self.spark = spark
        self._secrets = secrets
        self.project = project

    # -- credentials -----------------------------------------------------------------------------
    @property
    def secret_scope(self) -> str:
        scope = self.connection.secret_scope or (self.project.resolved_secret_scope if self.project else None)
        if not scope:
            raise MdifConfigError(f"MdifConfigError: connection '{self.connection.connection_id}' has no secret_scope")
        return scope

    def secret(self, logical_name: str) -> str:
        key = self.connection.secret_keys.get(logical_name)
        if not key:
            raise MdifConfigError(
                f"MdifConfigError: connection '{self.connection.connection_id}' has no secret_keys['{logical_name}']"
            )
        return self._secrets(self.secret_scope, key)

    # -- contract --------------------------------------------------------------------------------
    @abstractmethod
    def test_connection(self) -> TestResult: ...

    @abstractmethod
    def read_batch(self, request: ReadRequest) -> ReadResult: ...

    def discover(self, pattern: str | None = None) -> list[SourceObject]:
        raise NotImplementedError(f"{self.connector_type} does not support discovery")

    def resolve_database(self) -> str | None:
        """Current database for dynamic-database connections (MOHESR CHEDS). None when static."""
        return self.connection.database

    @staticmethod
    def timed(fn: Callable[[], Any]) -> tuple[Any, int]:
        t0 = time.monotonic()
        out = fn()
        return out, int((time.monotonic() - t0) * 1000)


_REGISTRY: dict[ConnectorType, type[BaseConnector]] = {}


def register_connector(*types: ConnectorType):
    def deco(cls: type[BaseConnector]) -> type[BaseConnector]:
        for t in types:
            _REGISTRY[ConnectorType(t)] = cls
        return cls
    return deco


def get_connector(connection: ConnectionConfig, spark: Any, secrets: SecretGetter | None = None,
                  project: ProjectConfig | None = None) -> BaseConnector:
    # import implementations so their @register_connector runs
    from mdif.connectors import files, uc_table  # noqa: F401
    from mdif.connectors.jdbc import connector  # noqa: F401

    cls = _REGISTRY.get(connection.connector_type)
    if cls is None:
        raise MdifConfigError(
            f"MdifConfigError: no connector registered for '{connection.connector_type}' yet "
            f"(available: {sorted(t.value for t in _REGISTRY)})"
        )
    return cls(connection, spark, secrets or dbutils_secret_getter(), project)


def registered_types() -> list[str]:
    from mdif.connectors import files, uc_table  # noqa: F401
    from mdif.connectors.jdbc import connector  # noqa: F401

    return sorted(t.value for t in _REGISTRY)
