from mdif.config.enums import ExecutionStatus, LoadMode
from mdif.config.models import DatasetConfig, ProjectConfig
from mdif.config.naming import Naming
from mdif.dq.runner import DQOutcome
from mdif.engine.ingest import DatasetOutcome
from mdif.engine.orchestration import NO_DATASETS, Services, batch_start, process_dataset
from mdif.engine.pipeline import PipelineOutcome
from mdif.logging.run_logger import RunLogger
from mdif.metadata.executor import RecordingExecutor


def ds(i, **kw):
    base = dict(project_code="demo", dataset_id=i, source_system_code="erp", connection_id="c", source_object=i)
    base.update(kw)
    return DatasetConfig(**base)


class Repo:
    def __init__(self, items):
        self.items = items

    def list(self, kind, where=None, active_only=False):
        return self.items


def svc(items, failed=()):
    n = Naming(ProjectConfig(project_code="demo", catalog="workspace", schema_prefix="demo"))
    x = RecordingExecutor(lambda sql: [{"dataset_id": f} for f in failed] if "vw_dataset_latest_attempt" in sql else [])
    return Services(x, n, Repo(items), RunLogger(x, n, log=lambda *_: None))


ITEMS = [ds("a", load_sequence=20), ds("b", load_sequence=10),
         ds("ev", load_type="STREAM", connection_id="eh", source_object="t"), ds("x", load_group_code="other")]


def test_batch_start_orders_and_leaves_streams_out():
    s = svc(ITEMS)
    start = batch_start(s, "default", None, LoadMode.INCREMENTAL, "job")
    assert start.datasets == ["b", "a"] and start.skipped_streams == ["ev"]
    assert any("`batch_run`" in q and "'Running'" in q for q in s.executor.statements)


def test_retry_mode_picks_only_retryable_failures():
    start = batch_start(svc(ITEMS, failed=["a"]), "default", None, "retry", "job")
    assert start.datasets == ["a"]


def test_empty_batch_gives_placeholder_for_for_each():
    start = batch_start(svc(ITEMS, failed=[]), "default", None, "retry", "job")
    assert start.datasets == [] and start.task_value_datasets == [NO_DATASETS]
    assert process_dataset(None, svc(ITEMS), "b1", NO_DATASETS, "incremental", log=lambda *_: None) is None


def test_reload_needs_window():
    import pytest
    with pytest.raises(ValueError):
        batch_start(svc(ITEMS), "default", None, "reload", "job")


def test_pipeline_status_rules():
    ok = DatasetOutcome("a", ExecutionStatus.SUCCEEDED, 1, "e1")
    assert PipelineOutcome(ok).status == "Succeeded"
    assert PipelineOutcome(ok, DQOutcome("a", "d", "Failed_DQ", "quarantine")).failed
    assert PipelineOutcome(ok, DQOutcome("a", "d", "ENGINE_ERROR", "quarantine")).status == "Failed"
    assert PipelineOutcome(ok, DQOutcome("a", "d", "Skipped", "flag")).status == "Succeeded"
    skipped = DatasetOutcome("a", ExecutionStatus.SKIPPED, 1)
    assert PipelineOutcome(skipped).status == "Skipped" and not PipelineOutcome(skipped).failed
