import streamlit as st
from pydantic import ValidationError

from mdif.metadata.repository import dump_bundle_yaml, load_bundle_yaml
from mdif_app import state, theme

theme.header("Config and audit", "Download the whole project as one YAML file to review or keep in Git, "
                                 "load a changed file back, and see who changed what.")
conn = state.require_warehouse()
store = state.require_store()
code = store.code

c1, c2 = st.columns(2, gap="large")
with c1:
    st.subheader("Download")
    st.caption("Connections, datasets, load groups and quality rules. Secret values are never included.")
    if st.button("Prepare YAML"):
        try:
            text = dump_bundle_yaml(store.repo.export_bundle())
            state.remember("export_yaml", text)
        except Exception as exc:  # noqa: BLE001
            state.error_box(exc, "Exporting the project")
    text = state.recall("export_yaml")
    if text:
        st.download_button("Download project YAML", text, file_name=f"{code}.project.yaml", mime="text/yaml",
                           type="primary")
        with st.expander("Show YAML"):
            st.code(text, language="yaml")

with c2:
    st.subheader("Load a changed file")
    st.caption("Rows are matched by their ids: changed rows are updated, new rows added, and nothing is deleted.")
    up = st.file_uploader("Project YAML", type=["yaml", "yml"], key="cfg_upload")
    if up is not None:
        try:
            bundle = load_bundle_yaml(up.getvalue().decode("utf-8"))
            if bundle.project.project_code != code:
                st.error(f"This file is for project '{bundle.project.project_code}', the open project is '{code}'.")
            else:
                st.success(f"Valid: {len(bundle.connections)} connections, {len(bundle.datasets)} datasets, "
                           f"{len(bundle.dq_rules)} rules.")
                if st.button("Load into the project", type="primary"):
                    res = store.repo.import_bundle(bundle, source="ui")
                    state.clear_cache()
                    st.success("Loaded: " + ", ".join(f"{k} +{v.inserted} ~{v.updated}" for k, v in res.items()
                                                       if v.inserted or v.updated) or "no changes")
        except (ValidationError, ValueError) as exc:
            st.error(f"The YAML is not valid:\n\n{exc}")
        except Exception as exc:  # noqa: BLE001
            state.error_box(exc, "Loading the YAML")

st.subheader("Audit trail")
try:
    audit = state.cached(f"cfg_audit_{code}", lambda: store.audit(200), ttl=30)
    if audit.empty:
        st.caption("No changes recorded yet.")
    else:
        st.dataframe(audit, hide_index=True, use_container_width=True)
except Exception as exc:  # noqa: BLE001
    state.error_box(exc, "Reading the audit trail")
state.refresh_button("cfg_")
