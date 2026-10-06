"""Connection test / discovery / preview, executed on Databricks serverless by the ops job.

The app never connects to sources itself: Databricks does, so a passing test proves the path the real
loads will use (egress, firewall, credentials in the secret scope).
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Callable
from typing import Any

from mdif.config.models import ProjectConfig
from mdif.deploy.jobs import (
    TERMINAL_STATES,
    find_job_id,
    get_run,
    ops_job_name,
    run_job_now,
    run_state,
    task_output,
)


class OpsError(RuntimeError):
    pass


def run_operation(w: Any, project: ProjectConfig, operation: str, connection_id: str, *, pattern: str = "",
                  source_schema: str = "", source_object: str = "", timeout_s: int = 900, poll_s: float = 4.0,
                  on_status: Callable[[str], None] = lambda _s: None,
                  sleep: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    job_id = find_job_id(w, ops_job_name(project))
    if job_id is None:
        raise OpsError(f"job {ops_job_name(project)} not found: run Deploy first")
    request_id = str(uuid.uuid4())
    run_id = run_job_now(w, job_id, {"operation": operation, "connection_id": connection_id, "pattern": pattern,
                                     "source_schema": source_schema, "source_object": source_object,
                                     "request_id": request_id})
    deadline = time.monotonic() + timeout_s
    run: dict[str, Any] = {}
    while True:
        run = get_run(w, run_id)
        life, result, message = run_state(run)
        on_status(f"{life.lower().replace('_', ' ')}" + (f" ({result.lower()})" if result else ""))
        if life in TERMINAL_STATES:
            break
        if time.monotonic() > deadline:
            raise OpsError(f"run {run_id} still {life} after {timeout_s}s")
        sleep(poll_s)
    raw = task_output(w, run)
    try:
        out = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        out = {}
    if not out:
        life, result, message = run_state(run)
        raise OpsError(f"ops run {run_id} ended {result or life}: {message or raw or 'no output'}")
    out["run_id"] = run_id
    out["run_url"] = f"{w.config.host.rstrip('/')}/jobs/{job_id}/runs/{run_id}"
    if out.get("output_path"):
        out["data"] = json.loads(w.files.download(out["output_path"]).contents.read().decode("utf-8"))
    return out
