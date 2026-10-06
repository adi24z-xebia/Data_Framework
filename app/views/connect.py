import streamlit as st

from mdif_app import state, theme
from mdif_app.workspace import (
    app_identity_available,
    connect_with_app_identity,
    connect_with_token,
    list_warehouses,
)

theme.header("Connect", "Sign in to the Databricks workspace you want to deploy to or operate. "
                        "Your token stays in this browser session only and is never saved.")

conn = state.connection()
if conn is None:
    with st.form("connect"):
        host = st.text_input("Workspace URL", placeholder="https://dbc-1234abcd-5678.cloud.databricks.com",
                             help="Copy it from your browser's address bar while signed in to Databricks.")
        token = st.text_input("Personal access token", type="password",
                              help="In Databricks: your user menu → Settings → Developer → Access tokens → Generate.")
        submitted = st.form_submit_button("Connect workspace", type="primary")
    if submitted:
        try:
            with st.spinner("Checking the token..."):
                state.set_connection(connect_with_token(host, token))
            st.rerun()
        except Exception as exc:  # noqa: BLE001
            state.error_box(exc, "Connecting to the workspace")
    if app_identity_available():
        st.divider()
        st.caption("This app is running inside Databricks and can use its own identity instead of a token.")
        if st.button("Use the app's identity"):
            try:
                state.set_connection(connect_with_app_identity())
                st.rerun()
            except Exception as exc:  # noqa: BLE001
                state.error_box(exc, "Signing in with the app identity")
    st.stop()

st.success(f"Connected to {conn.host} as {conn.user}.")

st.subheader("SQL warehouse")
st.caption("The app reads and writes the framework's tables through a SQL warehouse. "
           "On Free Edition, choose the Serverless Starter Warehouse.")
try:
    warehouses = state.cached("warehouses", lambda: list_warehouses(conn.w), ttl=300)
except Exception as exc:  # noqa: BLE001
    state.error_box(exc, "Listing SQL warehouses")
    warehouses = []
if not warehouses:
    st.warning("No SQL warehouse found. Create one in SQL Warehouses, then refresh.")
else:
    labels = {w["id"]: f"{w['name']}  ({w['state'].lower()}{', serverless' if w['serverless'] else ''})"
              for w in warehouses}
    ids = list(labels)
    current = ids.index(conn.warehouse_id) if conn.warehouse_id in ids else 0
    choice = st.selectbox("Warehouse", ids, index=current, format_func=labels.get)
    if st.button("Use this warehouse", type="primary", disabled=choice == conn.warehouse_id):
        conn.warehouse_id = choice
        conn.warehouse_name = next(w["name"] for w in warehouses if w["id"] == choice)
        state.set_connection(conn)
        state.clear_cache()
        state.flash("success", f"Using warehouse {conn.warehouse_name}. A stopped warehouse starts on first use.")
        st.rerun()

st.divider()
cols = st.columns(2)
with cols[0]:
    if conn.warehouse_id:
        st.page_link("views/deploy.py", label="Next: deploy or open a project", icon=":material/arrow_forward:")
with cols[1]:
    if st.button("Sign out", icon=":material/logout:"):
        state.set_connection(None)
        st.rerun()
