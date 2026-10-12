from datetime import date
from types import SimpleNamespace

import pytest

from mdif.config.models import DatasetConfig, ProjectConfig
from mdif_app.loads import ReleaseMissing, busy_groups, load_now, load_parameters
from tests.app.fakes import FakeW

P = ProjectConfig(project_code="demo", catalog="workspace", schema_prefix="demo")
PATHS = SimpleNamespace(folder="/Workspace/mdif", wheel="/Volumes/w/x.whl", project_yaml="/Volumes/w/p.yaml")


def _ds(i, group):
    return DatasetConfig(project_code="demo", dataset_id=i, source_system_code="erp", connection_id="erp",
                         source_object=i, load_group_code=group)


def test_parameters():
    assert load_parameters(["a", "b"], "full") == {"load_mode": "full", "only_datasets": "a,b",
                                                  "reload_from": "", "reload_to": ""}
    assert load_parameters(["a"], "incremental", date(2026, 10, 1))["reload_from"] == ""   # only for reload
    p = load_parameters(["a"], "reload", date(2026, 10, 1), date(2026, 10, 2))
    assert (p["reload_from"], p["reload_to"]) == ("2026-10-01", "2026-10-02")
    for bad in ((["a"], "reload"), ([], "full"), (["a"], "retry"),
                (["a"], "reload", date(2026, 10, 2), date(2026, 10, 1))):
        with pytest.raises(ValueError):
            load_parameters(*bad)


def test_load_now_refuses_when_the_wheel_is_not_uploaded():
    w = FakeW()
    with pytest.raises(ReleaseMissing, match="deploy the project again"):
        load_now(w, P, ["store_products"], "full", paths=PATHS)
    assert not w.jobs_by_name and w.last_run_params is None        # no job created, nothing started


def test_load_now_creates_the_adhoc_job_once():
    w = FakeW()
    w.uploaded[PATHS.wheel] = b"WHEEL"
    res = load_now(w, P, ["store_products"], "full", paths=PATHS)
    assert res.created_job and w.jobs_by_name["mdif_demo_adhoc"] == res.job_id == w.last_run_job
    assert w.last_run_params == {"load_mode": "full", "only_datasets": "store_products", "reload_from": "",
                                 "reload_to": ""}
    assert res.url.endswith(f"/jobs/{res.job_id}/runs/555")
    again = load_now(w, P, ["store_products"], "incremental")
    assert not again.created_job and again.job_id == res.job_id and len(w.jobs_by_name) == 1


def test_load_now_without_job_or_release():
    with pytest.raises(RuntimeError, match="Deploy"):
        load_now(FakeW(), P, ["a"], "full")


def test_busy_groups():
    w = FakeW()
    w.jobs_by_name.update({"mdif_demo_batch_erp_hourly": 10, "mdif_demo_batch_store_daily": 11})
    w.busy_jobs.add(11)
    out = busy_groups(w, P, [_ds("a", "erp_hourly"), _ds("b", "store_daily"), _ds("c", "store_daily"),
                             _ds("d", "default")])
    assert out == {"store_daily": ["b", "c"]}
