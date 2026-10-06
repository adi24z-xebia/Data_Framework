import streamlit as st

from mdif_app import state, theme

theme.header("Overview", "What came in from your sources, what passed the quality rules, and what was held back.")

conn = state.connection()
if conn is None or state.project() is None:
    st.subheader("Get started")
    st.markdown(
        "1. **Connect** to your Databricks workspace with its URL and a personal access token.\n"
        "2. **Deploy** the framework into a workspace folder and catalog you choose; the demo project is ready to go.\n"
        "3. **Add a connection** to a source and test it from Databricks.\n"
        "4. **Add datasets** by discovering tables, then **set quality rules** per dataset.\n"
        "5. **Run** a load group and follow it here and in Monitor.")
    st.page_link("views/connect.py" if conn is None else "views/deploy.py",
                 label="Connect workspace" if conn is None else "Deploy or open a project",
                 icon=":material/arrow_forward:")
    st.stop()

store = state.require_store()
code = store.code
try:
    counts = state.cached(f"ov_counts_{code}", store.layer_counts)
    conns = state.cached(f"ov_conns_{code}", store.connections)
    dq = state.cached(f"ov_dq_{code}", lambda: store.dq_runs(500))
    batches = state.cached(f"ov_batches_{code}", lambda: store.batches(10))
    alerts = state.cached(f"ov_alerts_{code}", store.alerts)
    sla = state.cached(f"ov_sla_{code}", store.sla_breaches)
except Exception as exc:  # noqa: BLE001
    state.error_box(exc, "Reading the project tables")
    st.stop()

checked = int(dq["input_rows"].astype(float).sum()) if not dq.empty else 0
theme.flow_strip(sources=sum(1 for c in conns if c.is_active), landing=int(counts["landing"].sum()),
                 bronze=int(counts["bronze"].sum()),
                 dq_checked=checked, silver=int(counts["silver"].sum()), quarantine=int(counts["quarantine"].sum()))

left, right = st.columns([3, 2], gap="large")
with left:
    st.subheader("Latest batches")
    if batches.empty:
        st.caption("No batches yet. Start one on the Runs page.")
        st.page_link("views/runs.py", label="Go to Runs", icon=":material/play_circle:")
    else:
        st.dataframe(batches[["started_at", "load_group_code", "load_mode", "status", "datasets_total",
                              "datasets_succeeded", "datasets_failed", "datasets_failed_dq", "duration_sec"]],
                     hide_index=True, use_container_width=True, column_config=theme.columns(**theme.BATCH_COLUMNS))
with right:
    st.subheader("Needs attention")
    if alerts.empty and sla.empty:
        st.caption("Nothing failing, and no dataset is past its SLA.")
    if not alerts.empty:
        for _, a in alerts.iterrows():
            st.markdown(f"{theme.pill(a['status'])} **{a['dataset_id']}** {a['error_category'] or ''}",
                        unsafe_allow_html=True)
            st.caption(str(a["error_message"] or "")[:240])
    if not sla.empty:
        for _, s in sla.iterrows():
            last = s["last_success_at"] or "never"
            st.markdown(f"{theme.pill('Late')} **{s['dataset_id']}**: last success {last}, SLA {s['sla_minutes']} min",
                        unsafe_allow_html=True)

st.subheader("Rows per dataset")
st.dataframe(counts, hide_index=True, use_container_width=True,
             column_config={"dataset_id": st.column_config.Column("Dataset"),
                            "landing": st.column_config.NumberColumn("Landing"),
                            "bronze": st.column_config.NumberColumn("Bronze"),
                            "silver": st.column_config.NumberColumn("Silver"),
                            "quarantine": st.column_config.NumberColumn("Quarantine")})
state.refresh_button("ov_")
