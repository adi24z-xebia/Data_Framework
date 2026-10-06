import pytest

from mdif.config.enums import LoadMode, LoadType, WriteMode
from mdif.config.models import ConnectionConfig, DatasetConfig
from mdif.engine.ingest import later_watermark
from mdif.engine.planner import order_datasets, plan_load

SQL = ConnectionConfig(project_code="demo", connection_id="c", connector_type="sqlserver", host="h",
                       secret_keys={"user": "u", "password": "p"})
DYN = ConnectionConfig(project_code="demo", connection_id="d", connector_type="sqlserver", host="h",
                       secret_keys={"user": "u", "password": "p"}, is_dynamic_database=True,
                       database_name_pattern="CHEDS_%")
FILES = ConnectionConfig(project_code="demo", connection_id="f", connector_type="files", auth_type="none")


def inc(**kw):
    base = dict(project_code="demo", dataset_id="o", source_system_code="erp", connection_id="c",
                source_object="orders", load_type="INCREMENTAL", watermark_column="m", primary_keys=["id"])
    base.update(kw)
    return DatasetConfig(**base)


def test_first_run_is_full_overwrite_then_incremental_merge():
    p = plan_load(inc(), SQL, LoadMode.INCREMENTAL, current_watermark=None)
    assert (p.effective_load_type, p.write_mode) == (LoadType.FULL, WriteMode.OVERWRITE)
    assert "first run" in p.reason and p.commit_watermark
    p2 = plan_load(inc(), SQL, LoadMode.INCREMENTAL, current_watermark="2026-10-05 10:00:00")
    assert (p2.effective_load_type, p2.write_mode, p2.watermark_from) == \
        (LoadType.INCREMENTAL, WriteMode.MERGE, "2026-10-05 10:00:00")


def test_initial_watermark_skips_full_first_run():
    p = plan_load(inc(initial_watermark="2026-01-01"), SQL, LoadMode.INCREMENTAL, None)
    assert p.effective_load_type == LoadType.INCREMENTAL and p.watermark_from == "2026-01-01"


@pytest.mark.parametrize("mode,flag", [(LoadMode.FULL, False), (LoadMode.INCREMENTAL, True)])
def test_forced_full(mode, flag):
    p = plan_load(inc(force_full_load=flag), SQL, mode, "2026-10-05")
    assert p.effective_load_type == LoadType.FULL


def test_dynamic_database_never_overwrites_and_reloads_on_change():
    p = plan_load(inc(connection_id="d"), DYN, LoadMode.INCREMENTAL, "2026-10-05", "CHEDS_2026", "CHEDS_2025")
    assert (p.effective_load_type, p.write_mode) == (LoadType.FULL, WriteMode.REPLACE_PARTITION)
    p2 = plan_load(inc(connection_id="d"), DYN, LoadMode.INCREMENTAL, "2026-10-05", "CHEDS_2026", "CHEDS_2026")
    assert p2.effective_load_type == LoadType.INCREMENTAL


def test_reload_never_commits_watermark():
    p = plan_load(inc(), SQL, LoadMode.RELOAD, "2026-10-05")
    assert p.effective_load_type == LoadType.INCREMENTAL and not p.commit_watermark and p.write_mode == WriteMode.MERGE


def test_files_incremental_uses_autoloader_state():
    d = inc(connection_id="f", primary_keys=[], watermark_column="_file_modification_time")
    p = plan_load(d, FILES, LoadMode.INCREMENTAL, None)
    assert p.effective_load_type == LoadType.INCREMENTAL and not p.commit_watermark and p.watermark_from is None


def test_order_and_selection():
    a = inc(dataset_id="a", priority=3, load_sequence=10)
    b = inc(dataset_id="b", priority=1, load_sequence=50)
    c = inc(dataset_id="c", priority=3, load_sequence=5, load_group_code="other")
    off = inc(dataset_id="z", is_active=False)
    assert [d.dataset_id for d in order_datasets([a, b, c, off])] == ["b", "c", "a"]
    assert [d.dataset_id for d in order_datasets([a, b, c], load_group="default")] == ["b", "a"]
    with pytest.raises(KeyError):
        order_datasets([a, off], only=["z"])


def test_later_watermark():
    assert later_watermark("2026-10-05 10:00:00", "2026-10-05 09:58:00", "timestamp") == "2026-10-05 10:00:00"
    assert later_watermark("2026-10-05 10:00:00", "2026-10-05 10:05:00", "timestamp") == "2026-10-05 10:05:00"
    assert later_watermark(None, "5", "integer") == "5"
    assert later_watermark("9", "10", "integer") == "10"
