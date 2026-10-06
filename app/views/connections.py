import pandas as pd
import streamlit as st
from pydantic import ValidationError

from mdif.config.enums import ConnectorType
from mdif.config.models import to_slug
from mdif_app import state, theme
from mdif_app.deployer import ensure_scope
from mdif_app.forms import FORMS, build_connection
from mdif_app.ops import run_operation

theme.header("Connections", "Where your data comes from. Credentials go to the project's Databricks secret scope; "
                            "tests run on Databricks, so they prove the same network path the loads use.")
conn = state.require_warehouse()
store = state.require_store()
code = store.code

try:
    connections = state.cached(f"cn_list_{code}", store.connections)
    tests = state.cached(f"cn_tests_{code}", lambda: store.connection_tests(100))
except Exception as exc:  # noqa: BLE001
    state.error_box(exc, "Reading connections")
    st.stop()

last_test = {}
if not tests.empty:
    for _, t in tests.iterrows():
        last_test.setdefault((t["connection_id"], t["operation"]), t)

if connections:
    rows = []
    for c in connections:
        t = last_test.get((c.connection_id, "test"))
        rows.append({"connection": c.connection_id, "type": FORMS[c.connector_type].title if c.connector_type in FORMS
                     else str(c.connector_type), "host": c.host or "", "database": c.database or "",
                     "active": c.is_active, "last test": (f"{t['status']} at {t['tested_at']}" if t is not None else "never")})
    st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
else:
    st.caption("No connections yet. Add the first one below.")

st.subheader("Add or edit a connection")
existing = {c.connection_id: c for c in connections}
pick = st.selectbox("Connection", ["New connection", *existing], key="cn_pick")
current = existing.get(pick)
types = list(FORMS)
ctype = st.selectbox("Source type", types, format_func=lambda t: FORMS[t].title,
                     index=types.index(current.connector_type) if current else 0, disabled=current is not None)
form = FORMS[ConnectorType(ctype)]
st.caption(form.description)
for note in form.notes:
    st.caption(note)
if not form.available:
    st.warning("You can save this connection now; loading from it arrives with the streaming connector.")

with st.form("conn_form"):
    c1, c2 = st.columns(2)
    cid = c1.text_input("Connection id", current.connection_id if current else "",
                        disabled=current is not None, help="Short and stable, e.g. erp_sql. Lower case and underscores.")
    display = c2.text_input("Display name", (current.display_name or "") if current else "")
    values = {}
    cols = st.columns(3)
    for i, f in enumerate(form.fields):
        cur = getattr(current, f.name, None) if current else None
        with cols[i % 3]:
            if f.kind == "int":
                values[f.name] = st.number_input(f.label, value=int(cur or f.default or 0) or None, step=1,
                                                 help=f.help or "Leave empty for the default port.")
            else:
                values[f.name] = st.text_input(f.label, cur or (f.default or ""), help=f.help)
    secrets = {}
    if form.secrets:
        st.markdown("**Credentials**")
        if current:
            st.caption("Leave a field empty to keep the stored value.")
        scols = st.columns(len(form.secrets))
        for sc, f in zip(scols, form.secrets, strict=True):
            secrets[f.name] = sc.text_input(f.label, type="password" if f.kind == "password" else "default",
                                            help=f.help)
    options = dict(current.options or {}) if current else {}   # keep options the form does not show (e.g. seed_demo)
    if form.option_fields:
        st.markdown("**Options**")
        ocols = st.columns(len(form.option_fields))
        for oc, f in zip(ocols, form.option_fields, strict=True):
            cur = (current.options or {}).get(f.name, f.default) if current else f.default
            with oc:
                if f.kind == "bool":
                    options[f.name] = st.checkbox(f.label, bool(cur))
                elif f.kind == "int":
                    options[f.name] = int(st.number_input(f.label, value=int(cur or 0), step=1))
                elif f.kind == "select":
                    options[f.name] = st.selectbox(f.label, f.options, index=f.options.index(cur) if cur in f.options else 0)
                else:
                    options[f.name] = st.text_input(f.label, str(cur or ""))
    b1, b2 = st.columns([1, 4])
    save = b1.form_submit_button("Save connection", type="primary")
    save_test = b2.form_submit_button("Save and test")

if save or save_test:
    connection_id = (current.connection_id if current else to_slug(cid or ""))
    missing = [f.label for f in form.fields if f.required and not str(values.get(f.name) or "").strip()]
    if not current:
        missing += [f.label for f in form.secrets if f.required and not secrets.get(f.name)]
    if missing:
        st.error("Fill in: " + ", ".join(missing))
        st.stop()
    try:
        cfg = build_connection(code, connection_id, ConnectorType(ctype), values, options, display,
                               current.secret_scope if current else None)
        scope = cfg.secret_scope or store.project.resolved_secret_scope
        typed = {k: v for k, v in secrets.items() if v}
        if typed:
            ensure_scope(conn.w, scope)
            for logical, value in typed.items():
                conn.w.secrets.put_secret(scope=scope, key=cfg.secret_keys[logical], string_value=value)
        res = store.save("connection", [cfg])
        state.clear_cache("cn_")
        state.clear_cache("ov_")
        st.success(f"Saved {connection_id} ({'new' if res.inserted else 'updated' if res.updated else 'no changes'})"
                   + (f"; stored {len(typed)} secret(s) in scope {scope}" if typed else "") + ".")
    except ValidationError as exc:
        st.error(f"Check the connection settings:\n\n{exc}")
        st.stop()
    except Exception as exc:  # noqa: BLE001
        state.error_box(exc, "Saving the connection")
        st.stop()
    if save_test:
        if not form.available:
            st.info("Testing arrives with this connector type.")
        else:
            with st.status("Testing from Databricks serverless (about a minute the first time)...",
                           expanded=True) as s:
                try:
                    out = run_operation(conn.w, store.project, "test", connection_id,
                                        on_status=lambda m: s.update(label=f"Testing: {m}"))
                    if out.get("ok"):
                        s.update(label=f"Connected in {out.get('latency_ms')} ms", state="complete")
                        st.success(out.get("message"))
                    else:
                        s.update(label="Test failed", state="error")
                        st.error(out.get("message"))
                    st.markdown(f"[Open the test run in Databricks]({out['run_url']})")
                    state.clear_cache("cn_")
                except Exception as exc:  # noqa: BLE001
                    s.update(label="Test could not run", state="error")
                    state.error_box(exc, "Running the connection test")

if current:
    st.divider()
    label = "Deactivate connection" if current.is_active else "Reactivate connection"
    if st.button(label, help="Datasets on an inactive connection are skipped by loads."):
        store.set_active("connection", {"connection_id": current.connection_id}, not current.is_active)
        state.clear_cache("cn_")
        st.rerun()
