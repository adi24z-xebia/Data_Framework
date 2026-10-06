import pandas as pd
import streamlit as st

from mdif_app import state, theme

theme.header("Monitor", "Quality results, rows held in quarantine, watermarks, schema changes and alerts.")
conn = state.require_warehouse()
store = state.require_store()
code = store.code

t_dq, t_q, t_wm, t_sc, t_al, t_ct = st.tabs(["Data quality", "Quarantine", "Watermarks", "Schema changes",
                                             "Alerts and SLA", "Connection tests"])


def show(key: str, fn, empty: str) -> pd.DataFrame:
    try:
        df = state.cached(key, fn, ttl=30)
    except Exception as exc:  # noqa: BLE001
        state.error_box(exc, "Reading the table")
        return pd.DataFrame()
    if df.empty:
        st.caption(empty)
    else:
        st.dataframe(df, hide_index=True, use_container_width=True)
    return df

with t_dq:
    st.markdown("**Scorecard by day, dataset and dimension**")
    score = show(f"mo_score_{code}", store.dq_scorecard, "No checks have run yet.")
    if not score.empty:
        chart = score.assign(pass_rate=pd.to_numeric(score["pass_rate"], errors="coerce"))
        latest = chart.sort_values("run_date").groupby(["dataset_id", "dq_dimension"]).tail(1)
        st.bar_chart(latest, x="dataset_id", y="pass_rate", color="dq_dimension", stack=False, height=260)
    st.markdown("**Latest DQ runs**")
    show(f"mo_dqruns_{code}", lambda: store.dq_runs(50), "No DQ runs yet.")

with t_q:
    datasets = state.cached(f"ds_list_{code}", store.datasets)
    q_ds = [d for d in datasets if str(d.effective_dq_mode(store.project)) == "quarantine"]
    if not q_ds:
        st.caption("No dataset uses quarantine mode.")
    else:
        pick = st.selectbox("Dataset", [d.dataset_id for d in q_ds], key="mo_q_ds")
        ds = next(d for d in q_ds if d.dataset_id == pick)
        st.caption(f"`{store.n.quarantine_table(ds).replace('`', '')}`: newest first, up to 200 rows. "
                   "failed_checks lists the error rules each row broke.")
        show(f"mo_q_{code}_{pick}", lambda: store.quarantine_rows(ds), "Nothing quarantined for this dataset.")

with t_wm:
    st.caption("Incremental loads read rows above these values next time (minus each dataset's look-back).")
    show(f"mo_wm_{code}", store.watermarks, "No watermarks yet: they appear after the first incremental-capable load.")

with t_sc:
    show(f"mo_sc_{code}", store.schema_changes, "No schema changes detected.")

with t_al:
    st.markdown("**Failed datasets with alerts on**")
    show(f"mo_al_{code}", store.alerts, "None.")
    st.markdown("**Late datasets (past their SLA)**")
    show(f"mo_sla_{code}", store.sla_breaches, "None.")

with t_ct:
    show(f"mo_ct_{code}", lambda: store.connection_tests(50), "No tests yet.")

state.refresh_button("mo_")
