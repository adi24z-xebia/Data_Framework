"""mdif control plane: deploy, configure and run the Metadata-Driven Ingestion Framework on any workspace.

    streamlit run app/main.py
"""

from __future__ import annotations

import sys
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
if str(APP_DIR) not in sys.path:          # so `import mdif_app` works however streamlit is launched
    sys.path.insert(0, str(APP_DIR))
_SRC = APP_DIR.parent / "src"
if _SRC.exists() and str(_SRC) not in sys.path:   # source checkout without `pip install -e .`
    sys.path.insert(0, str(_SRC))

import streamlit as st  # noqa: E402

import mdif  # noqa: E402
from mdif_app import state, theme  # noqa: E402

st.set_page_config(page_title="mdif control plane", page_icon=":material/conveyor_belt:", layout="wide")
theme.apply()

pages = {
    "Workspace": [
        st.Page("views/overview.py", title="Overview", icon=":material/water:", default=True),
        st.Page("views/connect.py", title="Connect", icon=":material/link:"),
        st.Page("views/deploy.py", title="Deploy", icon=":material/rocket_launch:"),
    ],
    "Configure": [
        st.Page("views/connections.py", title="Connections", icon=":material/cable:"),
        st.Page("views/datasets.py", title="Datasets", icon=":material/table:"),
        st.Page("views/quality.py", title="Data quality", icon=":material/rule:"),
    ],
    "Operate": [
        st.Page("views/runs.py", title="Runs", icon=":material/play_circle:"),
        st.Page("views/monitor.py", title="Monitor", icon=":material/monitoring:"),
        st.Page("views/config.py", title="Config and audit", icon=":material/history:"),
    ],
}

with st.sidebar:
    conn, proj = state.connection(), state.project()
    if conn:
        st.caption(f"Signed in as **{conn.user}**")
        st.caption(conn.host.replace("https://", ""))
        if conn.warehouse_name:
            st.caption(f"Warehouse: {conn.warehouse_name}")
    else:
        st.caption("Not connected")
    if proj:
        st.caption(f"Project **{proj.project_code}** in `{proj.resolved_catalog}`")
    st.caption(f"mdif {mdif.__version__}")

state.show_flash()
st.navigation(pages, position="sidebar").run()
