"""A fake databricks.sdk WorkspaceClient covering what the app calls."""
import io
import json
from types import SimpleNamespace


class FakeApi:
    def __init__(self, ws):
        self.ws, self.calls = ws, []

    def do(self, method, path, query=None, body=None):
        self.calls.append((method, path, query, body))
        jobs = self.ws.jobs_by_name
        if path.endswith("/jobs/list"):
            jid = jobs.get(query["name"])
            return {"jobs": [{"job_id": jid, "settings": {"name": query["name"]}}]} if jid else {}
        if path.endswith("/jobs/create"):
            jid = 100 + len(jobs)
            jobs[body["name"]] = jid
            return {"job_id": jid}
        if path.endswith("/jobs/reset"):
            return {}
        if path.endswith("/jobs/run-now"):
            self.ws.last_run_params, self.ws.last_run_job = body.get("job_parameters"), body["job_id"]
            return {"run_id": 555}
        if path.endswith("/jobs/runs/get"):
            self.ws.polls += 1
            done = self.ws.polls >= 2
            return {"run_id": 555, "tasks": [{"run_id": 556}],
                    "state": {"life_cycle_state": "TERMINATED" if done else "RUNNING",
                              "result_state": "SUCCESS" if done else None}}
        if path.endswith("/jobs/runs/get-output"):
            return {"notebook_output": {"result": json.dumps(self.ws.ops_result)}}
        if path.endswith("/jobs/runs/list"):
            if query.get("active_only") == "true":
                return {"runs": [{"run_id": 9}] if query["job_id"] in self.ws.busy_jobs else []}
            return {"runs": []}
        if path.endswith("/jobs/get"):
            return {"job_id": query["job_id"], "settings": self.ws.job_settings.get(query["job_id"], {})}
        if path.endswith("/jobs/update"):
            self.ws.updated.append(body)
            return {}
        raise AssertionError(f"unexpected {method} {path}")


class FakeW:
    def _file_metadata(self, path):
        from databricks.sdk.errors import NotFound
        if path not in self.uploaded and path not in self.files_store:
            raise NotFound(f"{path} not found")
        return SimpleNamespace(content_length=len(self.uploaded.get(path) or self.files_store.get(path) or b""))

    def __init__(self, ops_result=None, files=None):
        self.jobs_by_name, self.polls, self.last_run_params = {}, 0, None
        self.busy_jobs, self.job_settings, self.updated = set(), {}, []
        self.ops_result = ops_result or {"ok": True, "message": "connected", "latency_ms": 12}
        self.uploaded, self.imported, self.scopes, self.secrets_put = {}, [], set(), {}
        self.files_store = files or {}
        self.api_client = FakeApi(self)
        self.config = SimpleNamespace(host="https://dbc-test.cloud.databricks.com")
        ws = self
        self.workspace = SimpleNamespace(mkdirs=lambda p: None,
                                         import_=lambda **kw: ws.imported.append(kw["path"]))
        self.files = SimpleNamespace(
            upload=lambda path, data, overwrite=True: ws.uploaded.__setitem__(path, data.read()),
            download=lambda path: SimpleNamespace(contents=io.BytesIO(ws.files_store[path])),
            create_directory=lambda path: None,
            get_metadata=lambda path: ws._file_metadata(path),
            list_directory_contents=lambda path: [SimpleNamespace(name=p.rsplit("/", 1)[1], is_directory=False)
                                                  for p in ws.uploaded if p.rsplit("/", 1)[0] == path])
        self.secrets = SimpleNamespace(
            list_scopes=lambda: [SimpleNamespace(name=s) for s in ws.scopes],
            create_scope=lambda scope: ws.scopes.add(scope),
            put_secret=lambda scope, key, string_value: ws.secrets_put.__setitem__((scope, key), string_value))
        self.current_user = SimpleNamespace(me=lambda: SimpleNamespace(user_name="tester@example.com"))
        self.warehouses = SimpleNamespace(list=lambda: [SimpleNamespace(
            id="wh1", name="Serverless Starter Warehouse", state=SimpleNamespace(value="STOPPED"),
            enable_serverless_compute=True)])
