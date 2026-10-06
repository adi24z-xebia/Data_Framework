"""SQL executors.

Everything in mdif that touches tables does it through an executor, so the same code runs:
  * inside jobs and notebooks       -> SparkExecutor (spark.sql)
  * from the Streamlit control plane -> WarehouseExecutor (Statement Execution API)
  * in unit tests                    -> RecordingExecutor (no Databricks needed)
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class SqlExecutor(Protocol):
    def execute(self, sql: str) -> None: ...

    def query(self, sql: str) -> list[dict[str, Any]]: ...

    def current_user(self) -> str: ...


class SparkExecutor:
    def __init__(self, spark: Any):
        self.spark = spark
        self._user: str | None = None

    def execute(self, sql: str) -> None:
        self.spark.sql(sql)

    def query(self, sql: str) -> list[dict[str, Any]]:
        return [row.asDict(recursive=True) for row in self.spark.sql(sql).collect()]

    def current_user(self) -> str:
        if self._user is None:
            try:
                self._user = self.spark.sql("SELECT current_user() AS u").collect()[0]["u"]
            except Exception:  # pragma: no cover - only outside Databricks
                self._user = "unknown"
        return self._user


class WarehouseExecutor:
    """Runs SQL on a Databricks SQL warehouse via the Statement Execution API.

    Used by the control-plane app, which has a workspace URL and PAT but no Spark session.
    """

    TERMINAL = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}

    def __init__(self, workspace_client: Any, warehouse_id: str, poll_seconds: float = 1.0,
                 timeout_seconds: int = 600):
        self.w = workspace_client
        self.warehouse_id = warehouse_id
        self.poll_seconds = poll_seconds
        self.timeout_seconds = timeout_seconds
        self._user: str | None = None

    def _run(self, sql: str) -> Any:
        resp = self.w.statement_execution.execute_statement(
            statement=sql, warehouse_id=self.warehouse_id, wait_timeout="30s"
        )
        deadline = time.monotonic() + self.timeout_seconds
        while _state(resp) not in self.TERMINAL:
            if time.monotonic() > deadline:
                self.w.statement_execution.cancel_execution(resp.statement_id)
                raise TimeoutError(f"statement timed out after {self.timeout_seconds}s: {sql[:200]}")
            time.sleep(self.poll_seconds)
            resp = self.w.statement_execution.get_statement(resp.statement_id)
        if _state(resp) != "SUCCEEDED":
            err = getattr(resp.status, "error", None)
            msg = getattr(err, "message", None) or str(resp.status)
            raise RuntimeError(f"SQL failed ({_state(resp)}): {msg}\n-- statement --\n{sql[:2000]}")
        return resp

    def execute(self, sql: str) -> None:
        self._run(sql)

    def query(self, sql: str) -> list[dict[str, Any]]:
        resp = self._run(sql)
        manifest = resp.manifest
        if manifest is None or manifest.schema is None:
            return []
        cols = [c.name for c in manifest.schema.columns]
        rows: list[list[Any]] = list(resp.result.data_array or []) if resp.result else []
        chunk = resp.result.next_chunk_index if resp.result else None
        while chunk is not None:
            part = self.w.statement_execution.get_statement_result_chunk_n(resp.statement_id, chunk)
            rows.extend(part.data_array or [])
            chunk = part.next_chunk_index
        return [dict(zip(cols, r, strict=True)) for r in rows]

    def current_user(self) -> str:
        if self._user is None:
            self._user = self.w.current_user.me().user_name
        return self._user


def _state(resp: Any) -> str:
    state = getattr(getattr(resp, "status", None), "state", None)
    return getattr(state, "value", str(state))


class RecordingExecutor:
    """Test double: records SQL, answers queries from a responder function."""

    def __init__(self, responder: Callable[[str], list[dict[str, Any]]] | None = None,
                 user: str = "tester@example.com"):
        self.statements: list[str] = []
        self.responder = responder or (lambda sql: [])
        self.user = user

    def execute(self, sql: str) -> None:
        self.statements.append(sql)

    def query(self, sql: str) -> list[dict[str, Any]]:
        self.statements.append(sql)
        return self.responder(sql)

    def current_user(self) -> str:
        return self.user
