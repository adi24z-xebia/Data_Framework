import json
import math

import pandas as pd
import streamlit as st
from pydantic import ValidationError

from mdif.config.enums import DQFailurePolicy, DQMode
from mdif.config.models import DatasetConfig
from mdif.dq.check_builder import build_checks
from mdif.dq.models import RuleMapping
from mdif_app import state, theme

theme.header("Data quality", "Rules run with DQX after every Bronze load, on the rows that load wrote. "
                             "Rows that fail an error rule go to quarantine, or stay in Silver with a violation "
                             "flag, depending on the dataset's mode.")
conn = state.require_warehouse()
store = state.require_store()
code = store.code

try:
    datasets = state.cached(f"ds_list_{code}", store.datasets)
    library = state.cached("dq_library", store.rule_definitions, ttl=600)
except Exception as exc:  # noqa: BLE001
    state.error_box(exc, "Reading datasets and the rule library")
    st.stop()
if not datasets:
    st.info("Add datasets first.")
    st.page_link("views/datasets.py", label="Go to Datasets", icon=":material/table:")
    st.stop()

defs = {d.rule_code: d for d in library}
by_id = {d.dataset_id: d for d in datasets}
did = st.selectbox("Dataset", list(by_id), key="dq_ds")
ds: DatasetConfig = by_id[did]

# ----------------------------------------------------------------------------------- dataset settings
st.subheader("Mode")
modes = [m.value for m in DQMode]
effective = str(ds.effective_dq_mode(store.project))
c1, c2, c3 = st.columns(3)
mode = c1.radio("When a row fails an error rule", modes, index=modes.index(effective), horizontal=False,
                format_func={"quarantine": "Move it to quarantine", "flag": "Keep it, add a violation flag",
                             "off": "Do not check"}.get, key=f"mode_{did}")
policy = c2.radio("If the DQ engine itself fails", [p.value for p in DQFailurePolicy],
                  index=[p.value for p in DQFailurePolicy].index(str(ds.dq_failure_policy)),
                  format_func={"fail_open": "Pass rows on unchecked", "fail_closed": "Stop: write nothing to Silver"}.get,
                  key=f"pol_{did}")
thr = c3.number_input("Fail the dataset when error rows exceed (%)", 0.0, 100.0,
                      float(ds.dq_error_threshold_pct) if ds.dq_error_threshold_pct is not None else 100.0,
                      help="100 means never fail on volume.", key=f"thr_{did}")
if st.button("Save mode", key=f"save_mode_{did}"):
    try:
        data = ds.model_dump()
        data.update(dq_mode=mode, dq_enabled=mode != "off", dq_failure_policy=policy,
                    dq_error_threshold_pct=None if thr >= 100 else float(thr))
        store.save("dataset", [DatasetConfig(**data)])
        state.clear_cache("ds_")
        state.flash("success", f"Saved quality settings for {did}.")
        st.rerun()
    except Exception as exc:  # noqa: BLE001
        state.error_box(exc, "Saving the mode")
st.caption(f"Silver table `{store.n.silver_table(ds).replace('`', '')}`"
           + (f", quarantine table `{store.n.quarantine_table(ds).replace('`', '')}`" if mode == "quarantine" else ""))

# ----------------------------------------------------------------------------------- rules grid
st.subheader("Rules")
try:
    rules = state.cached(f"dq_rules_{code}_{did}", lambda: [r for r in store.rules(did) if r.is_active])
except Exception as exc:  # noqa: BLE001
    state.error_box(exc, "Reading rules")
    st.stop()

COLS = ["check_name", "rule_code", "criticality", "column_name", "check_columns", "allowed_values", "min_value",
        "max_value", "regex_pattern", "lookup_table", "lookup_columns", "sql_expression", "row_filter"]


def _to_row(r: RuleMapping) -> dict:
    d = r.model_dump(mode="json")
    for k in ("check_columns", "allowed_values", "lookup_columns"):
        d[k] = ", ".join(d.get(k) or [])
    return {k: d.get(k) for k in COLS}


grid = pd.DataFrame([_to_row(r) for r in rules], columns=COLS)
edited = st.data_editor(
    grid, num_rows="dynamic", hide_index=True, use_container_width=True, key=f"grid_{did}",
    column_config={
        "check_name": st.column_config.TextColumn("Check name", required=True),
        "rule_code": st.column_config.SelectboxColumn("Rule", options=sorted(defs), required=True),
        "criticality": st.column_config.SelectboxColumn("Severity", options=["error", "warn"], default="error"),
        "column_name": st.column_config.TextColumn("Column"),
        "check_columns": st.column_config.TextColumn("Columns (comma)", help="For multi-column rules."),
        "allowed_values": st.column_config.TextColumn("Allowed values (comma)"),
        "min_value": st.column_config.NumberColumn("Min"),
        "max_value": st.column_config.NumberColumn("Max"),
        "regex_pattern": st.column_config.TextColumn("Regex"),
        "lookup_table": st.column_config.TextColumn("Lookup table", help="Bronze table name of another dataset."),
        "lookup_columns": st.column_config.TextColumn("Lookup columns (comma)"),
        "sql_expression": st.column_config.TextColumn("SQL (true = pass)"),
        "row_filter": st.column_config.TextColumn("Only rows where"),
    })


def _rows_to_mappings(df: pd.DataFrame) -> tuple[list[RuleMapping], list[str]]:
    out, errs = [], []
    for i, r in df.iterrows():
        rec = {k: (None if (v is None or (isinstance(v, float) and math.isnan(v)) or v == "") else v)
               for k, v in r.items()}
        if not rec.get("check_name") and not rec.get("rule_code"):
            continue
        try:
            for k in ("check_columns", "allowed_values", "lookup_columns"):
                rec[k] = [x.strip() for x in str(rec.get(k) or "").split(",") if x.strip()]
            out.append(RuleMapping(project_code=code, dataset_id=did, criticality=rec.pop("criticality") or "error",
                                   **rec))
        except ValidationError as exc:
            errs.append(f"row {i + 1}: {exc.errors()[0]['msg']}")
    return out, errs


mappings, errors = _rows_to_mappings(edited)
for e in errors:
    st.error(e)

b1, b2 = st.columns([1, 4])
if b1.button("Save rules", type="primary", disabled=bool(errors), key=f"save_rules_{did}"):
    names = [m.check_name for m in mappings]
    if len(names) != len(set(names)):
        st.error("Each check name must be unique for the dataset.")
    else:
        try:
            res = store.save_rules(did, mappings)
            state.clear_cache(f"dq_rules_{code}_{did}")
            state.flash("success", f"Saved {len(mappings)} rule(s) for {did}: {res.inserted} new, {res.updated} changed. "
                                   "They apply from the next load.")
            st.rerun()
        except Exception as exc:  # noqa: BLE001
            state.error_box(exc, "Saving rules")

with st.expander("Preview the DQX checks these rules produce"):
    try:
        columns = state.cached(f"dq_cols_{code}_{did}", lambda: store.table_columns("bronze", ds.target_table))
    except Exception:  # noqa: BLE001
        columns = []
    if not columns:
        st.caption("The Bronze table does not exist yet, so missing-column checks cannot be previewed. "
                   "Every rule is shown as if its columns exist.")
        columns = sorted({c for m in mappings for c in ([m.column_name] if m.column_name else []) + m.check_columns})
    cs = build_checks(mappings, defs, columns, lambda t: t if "." in t else store.n.fq_table("bronze", t).replace("`", ""))
    st.markdown(f"{len(cs.built)} check(s) will run, {len(cs.skipped)} skipped.")
    for s in cs.skipped:
        st.markdown(f"{theme.pill('Skipped')} **{s.check_name}**: {s.reason}", unsafe_allow_html=True)
    st.code(json.dumps(cs.checks, indent=2), language="json")

with st.expander("DQX checks table (what last ran)"):
    st.caption(f"`{store.n.dqx_checks_table}` with run_config_name = `{did}`. Each DQ run compiles the rules above, "
               "saves them here with DQX's own TableChecksStorageConfig, loads them back and applies them. "
               "Load them in your own DQX code with DQEngine(ws).load_checks(TableChecksStorageConfig("
               f"location='{store.n.dqx_checks_table}', run_config_name='{did}')).")
    try:
        stored = state.cached(f"dq_dqx_{code}_{did}", lambda: store.dqx_checks(did))
        if stored.empty:
            st.caption("Nothing stored yet: the table fills on the dataset's next load.")
        else:
            st.dataframe(stored, hide_index=True, use_container_width=True)
    except Exception as exc:  # noqa: BLE001
        state.error_box(exc, "Reading the DQX checks table")

with st.expander("Rule library"):
    st.dataframe(pd.DataFrame([{"rule": d.rule_code, "dimension": d.dq_dimension, "function": d.check_function,
                                "custom": d.is_custom, "default severity": str(d.default_criticality),
                                "description": d.description} for d in library]),
                 hide_index=True, use_container_width=True)

st.subheader("Latest results")
try:
    results = state.cached(f"dq_res_{code}_{did}", lambda: store.check_results(did, 100))
except Exception as exc:  # noqa: BLE001
    results = pd.DataFrame()
    state.error_box(exc, "Reading results")
if results.empty:
    st.caption("No results yet: they appear after the next load of this dataset.")
else:
    st.dataframe(results, hide_index=True, use_container_width=True)
