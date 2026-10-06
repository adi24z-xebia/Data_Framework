"""Session state. The workspace client (and its token) live only in this server-side session: never
written to disk, cookies or logs, and gone when the session ends or the user signs out."""

from __future__ import annotations

from typing import Any

import streamlit as st

from mdif.config.models import ProjectConfig
from mdif_app.store import Store
from mdif_app.workspace import Connection

CONN, PROJECT = "mdif_connection", "mdif_project"


def connection() -> Connection | None:
    return st.session_state.get(CONN)


def set_connection(conn: Connection | None) -> None:
    if conn is None:
        for k in list(st.session_state.keys()):
            del st.session_state[k]
    else:
        st.session_state[CONN] = conn


def project() -> ProjectConfig | None:
    return st.session_state.get(PROJECT)


def set_project(p: ProjectConfig | None) -> None:
    st.session_state[PROJECT] = p
    st.session_state.pop("mdif_store", None)


def require_connection() -> Connection:
    conn = connection()
    if conn is None:
        st.info("Connect to a Databricks workspace to continue.")
        st.page_link("views/connect.py", label="Connect workspace", icon=":material/link:")
        st.stop()
    return conn


def require_warehouse() -> Connection:
    conn = require_connection()
    if not conn.warehouse_id:
        st.info("Choose a SQL warehouse; the app reads and writes framework tables through it.")
        st.page_link("views/connect.py", label="Choose a warehouse", icon=":material/database:")
        st.stop()
    return conn


def require_store() -> Store:
    conn = require_warehouse()
    p = project()
    if p is None:
        st.info("Open or deploy a project first.")
        st.page_link("views/deploy.py", label="Deploy or open a project", icon=":material/rocket_launch:")
        st.stop()
    store = st.session_state.get("mdif_store")
    if store is None or store.project is not p:
        store = Store(conn.executor(), p)
        st.session_state["mdif_store"] = store
    return store


def flash(kind: str, message: str) -> None:
    """Show a message after the next rerun (st.rerun clears anything shown before it)."""
    st.session_state.setdefault("mdif_flash", []).append((kind, message))


def show_flash() -> None:
    for kind, message in st.session_state.pop("mdif_flash", []):
        getattr(st, kind)(message)


def remember(key: str, value: Any) -> None:
    st.session_state[f"mdif_mem_{key}"] = value


def recall(key: str, default: Any = None) -> Any:
    return st.session_state.get(f"mdif_mem_{key}", default)


def cached(key: str, fn, ttl: float = 60.0):
    """Per-session cache for warehouse reads (each query costs ~1 s); `refresh_button` clears it."""
    import time

    store = st.session_state.setdefault("mdif_cache", {})
    hit = store.get(key)
    if hit and time.monotonic() - hit[0] < ttl:
        return hit[1]
    value = fn()
    store[key] = (time.monotonic(), value)
    return value


def clear_cache(prefix: str = "") -> None:
    store = st.session_state.get("mdif_cache", {})
    for k in [k for k in store if k.startswith(prefix)]:
        del store[k]


def refresh_button(prefix: str = "", label: str = "Refresh") -> None:
    if st.button(label, icon=":material/refresh:", key=f"refresh_{prefix or 'all'}"):
        clear_cache(prefix)
        st.rerun()


def error_box(exc: BaseException, what: str) -> None:
    """Errors say what failed and what to check, in plain words, with the raw message below."""
    from mdif.logging.error_classifier import classify

    info = classify(exc)
    hints = {
        "AUTH": "The token or credentials were rejected. Check the PAT, or the user and password of the source.",
        "NETWORK": "Databricks could not reach the host. Check the host name, port and the source's firewall.",
        "SCHEMA": "A table, column or schema was not found. Run Deploy, or check the names.",
        "CONFIG": "A setting is missing or invalid. The message below names it.",
        "TIMEOUT": "The operation took too long. Try again; check that the warehouse is running.",
    }
    st.error(f"{what} failed. {hints.get(str(info.category), '')}")
    with st.expander("Details"):
        st.code(info.message[:4000], language=None)
