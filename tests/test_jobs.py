from mdif.config.models import LoadGroup, ProjectConfig
from mdif.deploy.jobs import batch_job_spec, deploy_batch_jobs, job_name

P = ProjectConfig(project_code="demo", catalog="workspace", schema_prefix="demo")
G = LoadGroup(project_code="demo", load_group_code="erp_hourly", cron="0 0 * * * ?", max_concurrency=3)


def test_spec_shape():
    spec = batch_job_spec(P, G, "/Workspace/Shared/mdif/", "/Volumes/w/x.whl", "/Volumes/w/p.yaml", ["a@b.com"])
    assert spec["name"] == "mdif_demo_batch_erp_hourly" == job_name(P, "erp_hourly")
    keys = [t["task_key"] for t in spec["tasks"]]
    assert keys == ["batch_start", "process_datasets", "batch_finalize"]
    fe = spec["tasks"][1]["for_each_task"]
    assert fe["inputs"] == "{{tasks.batch_start.values.datasets}}" and fe["concurrency"] == 3
    it = fe["task"]["notebook_task"]
    assert it["notebook_path"] == "/Workspace/Shared/mdif/21_process_dataset"
    assert it["base_parameters"]["dataset_id"] == "{{input}}"
    assert it["base_parameters"]["batch_id"] == "{{tasks.batch_start.values.batch_id}}"
    assert spec["tasks"][2]["run_if"] == "ALL_DONE"
    assert spec["schedule"] == {"quartz_cron_expression": "0 0 * * * ?", "timezone_id": "UTC", "pause_status": "PAUSED"}
    params = {p["name"]: p["default"] for p in spec["parameters"]}
    assert params["wheel_path"] == "/Volumes/w/x.whl" and params["load_group"] == "erp_hourly"
    assert spec["email_notifications"] == {"on_failure": ["a@b.com"]}
    assert "new_cluster" not in str(spec) and "job_clusters" not in spec   # serverless


class FakeApi:
    def __init__(self, existing=None):
        self.existing, self.calls = existing or {}, []

    def do(self, method, path, query=None, body=None):
        self.calls.append((method, path, query, body))
        if path.endswith("/jobs/list"):
            jid = self.existing.get(query["name"])
            return {"jobs": [{"job_id": jid, "settings": {"name": query["name"]}}]} if jid else {}
        if path.endswith("/jobs/create"):
            return {"job_id": 77}
        return {}


class FakeW:
    def __init__(self, existing=None):
        self.api_client = FakeApi(existing)


def test_deploy_creates_then_resets_and_skips_inactive():
    w = FakeW()
    off = LoadGroup(project_code="demo", load_group_code="old", is_active=False)
    out = deploy_batch_jobs(w, P, [G, off], "/nb", "/w.whl", "/p.yaml")
    assert [(o["load_group"], o["action"], o["job_id"]) for o in out] == [("erp_hourly", "created", 77)]
    w2 = FakeW({"mdif_demo_batch_erp_hourly": 12})
    out2 = deploy_batch_jobs(w2, P, [G], "/nb", "/w.whl", "/p.yaml")
    assert out2[0]["action"] == "updated" and out2[0]["job_id"] == 12
    reset = [c for c in w2.api_client.calls if c[1].endswith("/jobs/reset")][0]
    assert reset[3]["job_id"] == 12 and reset[3]["new_settings"]["name"] == "mdif_demo_batch_erp_hourly"
