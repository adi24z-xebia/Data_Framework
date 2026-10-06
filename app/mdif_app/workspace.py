"""Connecting to a Databricks workspace with a URL and PAT, or with a Databricks App's own identity."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Any

from mdif.metadata.executor import WarehouseExecutor


@dataclass
class Connection:
    w: Any                  # databricks.sdk.WorkspaceClient
    host: str
    user: str
    auth: str               # "pat" | "app"
    warehouse_id: str | None = None
    warehouse_name: str | None = None

    def executor(self) -> WarehouseExecutor:
        if not self.warehouse_id:
            raise RuntimeError("choose a SQL warehouse on the Connect page first")
        return WarehouseExecutor(self.w, self.warehouse_id)


def normalize_host(host: str) -> str:
    h = (host or "").strip().rstrip("/")
    if not h:
        raise ValueError("enter the workspace URL, e.g. https://dbc-1234abcd-5678.cloud.databricks.com")
    if not re.match(r"^https?://", h):
        h = "https://" + h
    h = re.sub(r"(\.com|\.net)/.*$", r"\1", h)       # drop any path pasted from the browser bar
    return h


def connect_with_token(host: str, token: str) -> Connection:
    from databricks.sdk import WorkspaceClient

    if not token or not token.strip():
        raise ValueError("enter a personal access token (Settings → Developer → Access tokens)")
    h = normalize_host(host)
    w = WorkspaceClient(host=h, token=token.strip(), auth_type="pat")
    me = w.current_user.me()                         # fails fast on a bad URL or token
    return Connection(w, h, me.user_name or me.display_name or "unknown", "pat")


def app_identity_available() -> bool:
    """True when running as a Databricks App (the platform injects OAuth credentials)."""
    return bool(os.environ.get("DATABRICKS_CLIENT_ID") and os.environ.get("DATABRICKS_HOST"))


def connect_with_app_identity() -> Connection:
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    me = w.current_user.me()
    return Connection(w, w.config.host.rstrip("/"), me.user_name or "app", "app")


def list_warehouses(w: Any) -> list[dict[str, Any]]:
    out = []
    for wh in w.warehouses.list():
        state = getattr(wh.state, "value", str(wh.state))
        out.append({"id": wh.id, "name": wh.name, "state": state,
                    "serverless": bool(getattr(wh, "enable_serverless_compute", False))})
    out.sort(key=lambda d: (not d["serverless"], d["state"] != "RUNNING", d["name"]))
    return out
