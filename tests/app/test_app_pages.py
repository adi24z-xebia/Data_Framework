"""Every page renders without exceptions, signed out and signed in (fake workspace + fake store)."""
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from mdif.config.naming import Naming  # noqa: E402
from mdif.dq.models import load_rule_seed  # noqa: E402
from mdif.metadata.repository import load_bundle_yaml  # noqa: E402
from mdif_app.workspace import Connection  # noqa: E402
from tests.app.fakes import FakeW  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
MAIN = str(ROOT / "app" / "main.py")
PAGES = ["views/overview.py", "views/connect.py", "views/deploy.py", "views/connections.py", "views/datasets.py",
         "views/quality.py", "views/runs.py", "views/monitor.py", "views/config.py"]


class FakeStore:
    def __init__(self, bundle):
        self.b, self.project, self.n = bundle, bundle.project, Naming(bundle.project)
        self.code = bundle.project.project_code
        self.repo = self
        self.saved = []

    def save(self, kind, models):
        from mdif.metadata.repository import UpsertResult
        self.saved.append((kind, list(models)))
        return UpsertResult(inserted=0, updated=len(models))

    def connections(self): return self.b.connections
    def datasets(self): return self.b.datasets
    def load_groups(self): return self.b.load_groups
    def source_systems(self): return self.b.source_systems
    def rule_definitions(self): return load_rule_seed()
    def rules(self, dataset_id=None): return [r for r in self.b.dq_rules if not dataset_id or r.dataset_id == dataset_id]
    def table_columns(self, layer, table): return ["sku", "price", "valid_from"]
    def export_bundle(self): return self.b

    def layer_counts(self):
        return pd.DataFrame({"dataset_id": [d.dataset_id for d in self.b.datasets], "landing": 10, "bronze": 10,
                             "silver": 8, "quarantine": 2})

    def dqx_checks(self, dataset_id):
        return pd.DataFrame([{"name": "sku_present", "criticality": "error", "function": "is_not_null_and_not_empty",
                              "arguments": '{"column": "\\"sku\\""}', "filter": None}])

    def dq_runs(self, limit=50):
        return pd.DataFrame([{"dataset_id": "partner_prices", "dq_mode": "quarantine", "status": "Succeeded",
                              "input_rows": "10", "valid_rows": "8", "error_rows": "2", "warning_rows": "0"}])

    def batches(self, limit=30):
        return pd.DataFrame([{"batch_id": "b-1234567890", "load_group_code": "files_daily", "load_mode": "full",
                              "status": "Succeeded", "triggered_by": "job", "started_at": "2026-10-06 08:00:00",
                              "ended_at": "2026-10-06 08:02:00", "duration_sec": "120", "datasets_total": "1",
                              "datasets_succeeded": "1", "datasets_failed": "0", "datasets_failed_dq": "0",
                              "datasets_skipped": "0"}])

    def executions(self, batch_id):
        return pd.DataFrame([{"dataset_id": "partner_prices", "stage": "load", "attempt": "1", "status": "Failed",
                              "error_category": "NETWORK", "error_message": "Connection refused"}])

    def alerts(self): return pd.DataFrame()
    def sla_breaches(self): return pd.DataFrame()
    def connection_tests(self, limit=30): return pd.DataFrame()
    def check_results(self, dataset_id, limit=200): return pd.DataFrame()

    def dq_scorecard(self):
        return pd.DataFrame([{"run_date": "2026-10-06", "dataset_id": "partner_prices", "dq_dimension": "Validity",
                              "checks": "3", "rows_checked": "10", "error_rows": "2", "warning_rows": "0",
                              "pass_rate": "0.8"}])

    def quarantine_rows(self, ds, limit=200): return pd.DataFrame([{"sku": "SKU-301", "failed_checks": "[x]"}])
    def watermarks(self): return pd.DataFrame()
    def schema_changes(self, limit=100): return pd.DataFrame()
    def audit(self, limit=200): return pd.DataFrame()


def signed_in():
    bundle = load_bundle_yaml((ROOT / "demo" / "project.yaml").read_text())
    w = FakeW()
    for g in bundle.load_groups:
        w.jobs_by_name[f"mdif_demo_batch_{g.load_group_code}"] = 10
    conn = Connection(w, w.config.host, "tester@example.com", "pat", "wh1", "Serverless Starter Warehouse")
    store = FakeStore(bundle)
    return {"mdif_connection": conn, "mdif_project": bundle.project, "mdif_store": store}


def run_page(page, session=None):
    at = AppTest.from_file(MAIN, default_timeout=30)
    for k, v in (session or {}).items():
        at.session_state[k] = v
    at.run()
    if page != "views/overview.py":
        at.switch_page(page)
        at.run()
    return at


@pytest.mark.parametrize("page", PAGES)
def test_pages_signed_out(page):
    at = run_page(page)
    assert not at.exception, at.exception
    text = " ".join(m.value for m in at.markdown) + " ".join(i.value for i in at.info)
    if page == "views/connect.py":
        assert at.text_input and at.button is not None
    elif page != "views/overview.py":
        assert "Connect" in text or "connect" in text


@pytest.mark.parametrize("page", PAGES)
def test_pages_signed_in(page):
    at = run_page(page, signed_in())
    assert not at.exception, [e.message for e in at.exception]
    assert not at.error, [e.value for e in at.error]


def test_overview_shows_flow_strip():
    at = run_page("views/overview.py", signed_in())
    html = " ".join(m.value for m in at.markdown)
    assert "mdif-flow" in html and "Quarantine" in html


def test_quality_preview_lists_checks():
    at = run_page("views/quality.py", signed_in())
    assert any("check(s) will run" in m.value for m in at.markdown)


def _datasets_page(session):
    at = run_page("views/datasets.py", session)
    assert not at.exception, [e.message for e in at.exception]
    return at


def test_edit_load_group_schedule_and_members():
    from datetime import time

    session = signed_in()
    at = _datasets_page(session)
    at.selectbox(key="lg_pick").set_value("store_daily").run()
    k = "lg_store_daily"
    assert at.button_group(key=f"{k}_freq").value == "daily"            # 0 30 6 * * ? read back as daily
    at.button_group(key=f"{k}_freq").set_value("weekly").run()
    at.button_group(key=f"{k}_days").set_value(["MON", "WED"]).run()
    at.time_input(key=f"{k}_at").set_value(time(6, 30)).run()
    at.selectbox(key=f"{k}_tz").set_value("Asia/Dubai").run()
    assert any("Every Mon, Wed at 06:30 (Asia/Dubai)" in i.value for i in at.info)
    at.multiselect(key=f"{k}_add").set_value(["partner_prices"]).run()
    at.button(key=f"{k}_save").click().run()
    assert not at.exception and not at.error, [e.value for e in at.error]
    saved = dict(session["mdif_store"].saved)
    group = saved["load_group"][0]
    assert (group.load_group_code, group.cron, group.timezone) == ("store_daily", "0 30 6 ? * MON,WED", "Asia/Dubai")
    assert group.description and group.max_concurrency == 1                    # untouched settings kept
    assert [(d.dataset_id, d.load_group_code) for d in saved["dataset"]] == [("partner_prices", "store_daily")]
    assert any("Update the job of 'store_daily'" in m.value for m in at.markdown)


def test_new_load_group_rejects_reserved_code():
    session = signed_in()
    at = _datasets_page(session)
    at.text_input(key="lg_new_code").set_value("adhoc").run()
    at.button(key="lg_new_save").click().run()
    assert at.error and not session["mdif_store"].saved


def _wheel_path(session):
    from mdif_app.deployer import deploy_paths
    from mdif_app.release import find_release
    return deploy_paths(session["mdif_project"], find_release()).wheel


def test_load_now_needs_the_wheel_in_the_workspace():
    session = signed_in()
    w = session["mdif_connection"].w
    w.jobs_by_name["mdif_demo_adhoc"] = 42
    at = _datasets_page(session)
    at.multiselect(key="ds_now_ds").set_value(["store_products"]).run()
    at.button(key="ds_now_go").click().run()
    assert not at.exception
    assert any("deploy the project again" in e.value for e in at.error)
    assert w.last_run_params is None


def test_load_now_starts_the_adhoc_job():
    session = signed_in()
    w = session["mdif_connection"].w
    w.jobs_by_name["mdif_demo_adhoc"] = 42
    w.uploaded[_wheel_path(session)] = b"WHEEL"
    at = _datasets_page(session)
    at.multiselect(key="ds_now_ds").set_value(["store_products"]).run()
    at.selectbox(key="ds_now_mode").set_value("full").run()
    at.button(key="ds_now_go").click().run()
    assert not at.exception and not at.error, [e.value for e in at.error]
    assert w.last_run_job == 42
    assert w.last_run_params == {"load_mode": "full", "only_datasets": "store_products", "reload_from": "",
                                 "reload_to": ""}
