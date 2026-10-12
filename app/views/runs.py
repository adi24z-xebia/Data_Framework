from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from mdif.demo import (
    demo_folder,
    demo_schema,
    is_demo_connection,
    is_demo_file_dataset,
    simulate_source_changes,
)
from mdif.deploy.jobs import (
    deploy_adhoc_job,
    deploy_batch_jobs,
    find_job_id,
    job_name,
    list_runs,
    run_job_now,
    run_state,
)
from mdif_app import state, theme
from mdif_app.deployer import deploy_paths, drop_next_demo_file
from mdif_app.panels import load_now_panel, release_ready
from mdif_app.release import find_release

theme.header("Runs", "Start a load group, follow its job runs in Databricks, and see what every dataset did.")
conn = state.require_warehouse()
store = state.require_store()
code = store.code

try:
    groups = state.cached(f"ds_groups_{code}", store.load_groups)
    datasets = state.cached(f"ds_list_{code}", store.datasets)
    jobs = state.cached(f"rn_jobs_{code}", lambda: {g.load_group_code: find_job_id(conn.w, job_name(store.project,
                                                                                                     g.load_group_code))
                                                    for g in groups}, ttl=120)
except Exception as exc:  # noqa: BLE001
    state.error_box(exc, "Reading load groups and jobs")
    st.stop()

missing = [g for g, j in jobs.items() if j is None]
if missing:
    st.warning(f"No job yet for: {', '.join(missing)}. Use 'Update jobs' to create them.")

# ----------------------------------------------------------------------------------------- start
st.subheader("Start a run")
active_groups = [g.load_group_code for g in groups if g.is_active and jobs.get(g.load_group_code)]
if not active_groups:
    st.caption("No load group has a job yet.")
else:
    with st.form("run"):
        c1, c2 = st.columns(2)
        group = c1.selectbox("Load group", active_groups)
        mode = c2.selectbox("Load mode", ["incremental", "full", "reload", "retry"], format_func={
            "incremental": "Incremental: only new or changed rows", "full": "Full: reload everything",
            "reload": "Reload a window (watermark unchanged)", "retry": "Retry: only datasets that failed"}.get)
        only = st.multiselect("Only these datasets (optional)", [d.dataset_id for d in datasets],
                              help="Leave empty to run the whole group.")
        c3, c4 = st.columns(2)
        r_from = c3.text_input("Reload from", "", help="Reload mode only, e.g. 2026-10-01")
        r_to = c4.text_input("Reload to", "", help="Reload mode only, exclusive, e.g. 2026-10-02")
        start = st.form_submit_button("Run now", type="primary")
    if start:
        if mode == "reload" and not (r_from or r_to):
            st.error("A reload needs 'Reload from' and/or 'Reload to'.")
        else:
            try:
                job_id = jobs[group]
                run_id = run_job_now(conn.w, job_id, {"load_mode": mode, "only_datasets": ",".join(only),
                                                      "reload_from": r_from, "reload_to": r_to})
                state.clear_cache("rn_runs_")
                state.flash("success", f"Started {job_name(store.project, group)}: "
                                       f"[open run {run_id}]({conn.host}/jobs/{job_id}/runs/{run_id})")
                st.rerun()
            except Exception as exc:  # noqa: BLE001
                state.error_box(exc, "Starting the run")

with st.expander("Ad-hoc load: chosen datasets now, outside their load group"):
    load_now_panel(conn, store, datasets, key="rn_now")

# ----------------------------------------------------------------------------------------- demo helpers
connections = state.cached(f"cn_list_{code}", store.connections)
demo_conns = [c for c in connections if is_demo_connection(c) and c.is_active]
demo_ds = [d for d in datasets if is_demo_file_dataset(d)]
if demo_conns or demo_ds:
    with st.expander("Demo data"):
        st.caption("Make the next run show something new: change rows in the demo ERP source, or drop the next "
                   "sample file (it adds a column, so the run also shows schema drift).")
        c1, c2 = st.columns(2)
        for cn in demo_conns:
            if c1.button(f"Simulate source changes ({cn.connection_id})", key=f"sim_{cn.connection_id}"):
                try:
                    counts = simulate_source_changes(store.x, str(cn.database), demo_schema(cn))
                    state.flash("success", "Source changed: 10 orders shipped, 5 new orders, 3 lines updated, "
                                           "5 invoices paid, 1 new customer. Now: "
                                + ", ".join(f"{k} {v}" for k, v in counts.items()) + ". Run an incremental load.")
                    st.rerun()
                except Exception as exc:  # noqa: BLE001
                    state.error_box(exc, "Changing the demo source")
        for ds in demo_ds:
            if c2.button(f"Drop the next demo file ({ds.dataset_id})", key=f"dropnext_{ds.dataset_id}"):
                try:
                    name = drop_next_demo_file(conn.w, store.n.landing_incoming_path(ds),
                                               folder=demo_folder(ds) or "partner_prices")
                    state.flash("success" if name else "info",
                                f"Dropped {name}. Run {ds.load_group_code} to load it." if name
                                else "All demo files are already there. Upload your own on the Datasets page.")
                    st.rerun()
                except Exception as exc:  # noqa: BLE001
                    state.error_box(exc, "Dropping the demo file")

# ----------------------------------------------------------------------------------------- jobs
with st.expander("Update jobs", expanded=bool(missing)):
    st.caption("Creates missing jobs and updates existing ones from the current load groups (schedule, "
               "parallelism), pauses the schedule of inactive groups, and updates the on-demand (Load now) job. "
               "Notebooks and the wheel must already be deployed.")
    paused = st.checkbox("Keep schedules paused", True)
    if st.button("Update jobs"):
        try:
            paths = deploy_paths(store.project, find_release())
            if release_ready(conn.w, paths):
                out = deploy_batch_jobs(conn.w, store.project, groups, paths.folder, paths.wheel,
                                        paths.project_yaml, schedule_paused=paused)
                out.append(deploy_adhoc_job(conn.w, store.project, paths.folder, paths.wheel, paths.project_yaml))
                state.clear_cache("rn_")
                state.flash("success", "Jobs: " + ", ".join(f"{j['name']} {j['action']}" for j in out))
                st.rerun()
        except Exception as exc:  # noqa: BLE001
            state.error_box(exc, "Updating jobs")

# ----------------------------------------------------------------------------------------- recent job runs
st.subheader("Recent job runs")
show_group = st.selectbox("Job", [g for g, j in jobs.items() if j], key="runs_group") if any(jobs.values()) else None
if show_group:
    job_id = jobs[show_group]
    try:
        runs = state.cached(f"rn_runs_{code}_{show_group}", lambda: list_runs(conn.w, job_id, 20), ttl=20)
    except Exception as exc:  # noqa: BLE001
        runs = []
        state.error_box(exc, "Listing job runs")
    rows = []
    for r in runs:
        life, result, msg = run_state(r)
        start_ms = r.get("start_time") or 0
        rows.append({"run": r.get("run_id"),
                     "started": datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                     if start_ms else "",
                     "state": (result or life).title().replace("_", " "),
                     "minutes": round((r.get("run_duration") or r.get("execution_duration") or 0) / 60000, 1),
                     "trigger": str(r.get("trigger") or "").lower(),
                     "open": f"{conn.host}/jobs/{job_id}/runs/{r.get('run_id')}"})
    if rows:
        st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True,
                     column_config={"open": st.column_config.LinkColumn("Open", display_text="Open run")})
    else:
        st.caption("No runs yet.")
    state.refresh_button("rn_runs_")

# ----------------------------------------------------------------------------------------- batches
st.subheader("Batches")
try:
    batches = state.cached(f"rn_batches_{code}", lambda: store.batches(30), ttl=20)
except Exception as exc:  # noqa: BLE001
    batches = pd.DataFrame()
    state.error_box(exc, "Reading batches")
if batches.empty:
    st.caption("No batches yet.")
else:
    st.dataframe(batches, hide_index=True, use_container_width=True, column_config=theme.columns(**theme.BATCH_COLUMNS))
    bid = st.selectbox("Show what each dataset did in batch", batches["batch_id"].tolist(),
                       format_func=lambda b: f"{b[:8]}  {batches.set_index('batch_id').loc[b, 'started_at']}  "
                                             f"{batches.set_index('batch_id').loc[b, 'status']}")
    try:
        ex = state.cached(f"rn_exec_{bid}", lambda: store.executions(bid), ttl=20)
        st.dataframe(ex, hide_index=True, use_container_width=True)
        failed = ex[ex["status"].isin(["Failed", "Failed_DQ"])] if not ex.empty else ex
        for _, f in failed.iterrows():
            with st.expander(f"{f['dataset_id']} ({f['stage']}): {f['status']} {f['error_category'] or ''}"):
                st.code(str(f["error_message"] or "")[:4000], language=None)
    except Exception as exc:  # noqa: BLE001
        state.error_box(exc, "Reading the batch")
