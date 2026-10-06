from datetime import datetime, timedelta

import pytest

from mdif.config.enums import BatchStatus, LoadMode
from mdif.logging.run_logger import RunLogger
from mdif.metadata.executor import RecordingExecutor


class Clock:
    def __init__(self):
        self.t = datetime(2026, 10, 5, 9, 0, 0)

    def __call__(self):
        self.t += timedelta(seconds=10)
        return self.t



@pytest.fixture
def logger(naming):
    x = RecordingExecutor()
    return x, RunLogger(x, naming, job_run_id="42", clock=Clock(), log=lambda *_: None)


def test_execution_success_writes_running_then_succeeded(logger):
    x, lg = logger
    with lg.execution("b1", "erp_sales_orders", attempt=1, stage="load", write_mode="merge") as ex:
        ex.update(landing_path="/Volumes/x")
        ex.succeed(rows_read=10, rows_written=9, watermark_to="2026-10-05T08:00:00", details={"numOutputRows": 9})
    inserts = [s for s in x.statements if s.startswith("INSERT INTO `workspace`.`demo_logs`.`execution_log`")]
    assert len(inserts) == 2
    assert "'Running'" in inserts[0] and "'Succeeded'" in inserts[1]
    assert "'/Volumes/x'" in inserts[1] and "'merge'" in inserts[1]
    assert '{"numOutputRows": 9}' in inserts[1]
    assert "'42'" in inserts[1]


def test_exception_logs_failed_with_category_and_reraises(logger):
    x, lg = logger
    with pytest.raises(RuntimeError):
        with lg.execution("b1", "erp_customers"):
            raise RuntimeError("Login failed for user 'sa'")
    final = x.statements[-1]
    assert "'Failed'" in final and "'AUTH'" in final


def test_block_without_outcome_is_failed(logger):
    x, lg = logger
    with lg.execution("b1", "erp_customers"):
        pass
    assert "'Failed'" in x.statements[-1]


def test_finish_twice_raises(logger):
    _, lg = logger
    ex = lg.start_execution("b1", "d")
    ex.succeed()
    with pytest.raises(RuntimeError):
        ex.skip()


@pytest.mark.parametrize("counts,status", [
    ({}, BatchStatus.SUCCEEDED),
    ({"Succeeded": 3}, BatchStatus.SUCCEEDED),
    ({"Succeeded": 2, "Skipped": 1}, BatchStatus.SUCCEEDED),
    ({"Succeeded": 2, "Failed": 1}, BatchStatus.PARTIAL_FAILURE),
    ({"Failed": 2}, BatchStatus.FAILED),
    ({"Failed_DQ": 1}, BatchStatus.FAILED),
    ({"Succeeded": 1, "Running": 1}, BatchStatus.PARTIAL_FAILURE),
])
def test_rollup_rules(counts, status):
    assert RunLogger.rollup_status(counts)[0] == status


def test_finalize_sweeps_orphans_and_writes_final_batch_event(naming):
    def responder(sql):
        if "count(*) AS n" in sql and "status = 'Running'" in sql:
            return [{"n": 1}]
        if "GROUP BY status" in sql:
            return [{"status": "Succeeded", "n": 2}, {"status": "Failed", "n": 1}]
        if "vw_batch_run_latest" in sql:
            return [{"started_at": "2026-10-05T08:59:00", "load_group_code": "erp_hourly",
                     "load_mode": "incremental", "triggered_by": "schedule", "parameters": "{}"}]
        return []

    x = RecordingExecutor(responder)
    lg = RunLogger(x, naming, clock=Clock(), log=lambda *_: None)
    summary = lg.finalize_batch("b1")
    assert summary.status == BatchStatus.PARTIAL_FAILURE
    assert summary.swept_orphans == 1 and summary.total == 3
    sweep = next(s for s in x.statements if s.startswith("INSERT INTO") and "SELECT uuid()" in s)
    assert "'TRANSIENT'" in sweep and "WHERE batch_id = 'b1' AND status = 'Running'" in sweep
    final = x.statements[-1]
    assert "`batch_run`" in final and "'PartialFailure'" in final and "'erp_hourly'" in final


def test_start_batch_and_watermarks(naming):
    x = RecordingExecutor(lambda sql: [{"watermark_value": "2026-10-05T08:00:00"}] if "vw_watermark_current" in sql else [])
    lg = RunLogger(x, naming, clock=Clock(), log=lambda *_: None)
    b = lg.start_batch("erp_hourly", LoadMode.INCREMENTAL, parameters={"only_datasets": ["a"]})
    assert b.batch_id and "'Running'" in x.statements[0]
    lg.record_watermark("d", "2026-10-05T09:00:00", "timestamp", "e1", b.batch_id)
    lg.record_watermark("d", None, "timestamp", "e1", b.batch_id)  # None is ignored
    assert sum("watermark_history" in s for s in x.statements) == 1
    assert lg.current_watermark("d") == "2026-10-05T08:00:00"
