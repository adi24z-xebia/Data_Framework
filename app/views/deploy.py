import pandas as pd
import streamlit as st
from pydantic import ValidationError

from mdif.config.enums import DQMode
from mdif.config.models import ProjectConfig
from mdif.config.naming import LAYERS, Naming
from mdif_app import state, theme
from mdif_app.deployer import bundle_from_project, bundle_from_yaml_text, deploy, deploy_paths
from mdif_app.release import find_release
from mdif_app.store import Store

theme.header("Deploy", "Install the framework into a workspace folder and catalog, or open a project that is "
                       "already deployed. Running Deploy again upgrades in place; nothing is duplicated.")
conn = state.require_warehouse()
release = find_release()

tab_deploy, tab_open = st.tabs(["Deploy a project", "Open a deployed project"])

# --------------------------------------------------------------------------------------------- deploy
with tab_deploy:
    if release.problems:
        st.error("This app's release is incomplete: " + "; ".join(release.problems))
    else:
        st.caption(f"Release mdif {release.version}: {release.wheel.name}, {len(release.notebooks)} notebooks.")

    start = st.radio("Start from", ["Demo project", "Project YAML file", "Empty project"], horizontal=True,
                     help="The demo has an Azure SQL ERP, Event Hubs events and partner file drops, "
                          "with quality rules. You can change everything later.")
    base_bundle = None
    if start == "Demo project" and release.demo_yaml:
        base_bundle = bundle_from_yaml_text(release.demo_yaml.read_text())
    elif start == "Project YAML file":
        up = st.file_uploader("Project YAML", type=["yaml", "yml"])
        if up is not None:
            try:
                base_bundle = bundle_from_yaml_text(up.getvalue().decode("utf-8"))
                st.success(f"Valid: {len(base_bundle.connections)} connections, {len(base_bundle.datasets)} datasets, "
                           f"{len(base_bundle.dq_rules)} quality rules.")
            except (ValidationError, ValueError) as exc:
                st.error(f"The YAML is not valid:\n\n{exc}")
    p0 = base_bundle.project if base_bundle else ProjectConfig(project_code="myproject", catalog="workspace",
                                                               schema_prefix="myproject")

    with st.form("project"):
        c1, c2, c3 = st.columns(3)
        project_code = c1.text_input("Project code", p0.project_code, help="Lower case, digits, underscores.")
        domain_code = c2.text_input("Domain", p0.domain_code)
        env = c3.text_input("Environment", p0.env)
        c4, c5, c6 = st.columns(3)
        catalog = c4.text_input("Catalog", p0.resolved_catalog,
                                help="Free Edition: 'workspace' works without extra rights.")
        prefix = c5.text_input("Schema prefix", p0.schema_prefix or "",
                               help="Schemas become <prefix>_meta, <prefix>_logs, <prefix>_bronze, ... Leave empty for plain names.")
        create_catalog = c6.checkbox("Create the catalog if missing", p0.create_catalog)
        folder = st.text_input("Workspace folder", p0.workspace_folder,
                               help="Notebooks are imported here and the jobs point at them.")
        c7, c8 = st.columns(2)
        dq_mode = c7.selectbox("Default data quality mode", [m.value for m in DQMode],
                               index=[m.value for m in DQMode].index(str(p0.default_dq_mode)),
                               help="quarantine: failing rows go to a quarantine table. flag: all rows stay, "
                                    "with violation flags. off: no checks.")
        owner = c8.text_input("Owner", p0.owner or "")
        st.markdown("**Options**")
        o1, o2, o3 = st.columns(3)
        import_config = o1.checkbox("Import connections, datasets and rules", base_bundle is not None,
                                    disabled=base_bundle is None)
        make_jobs = o2.checkbox("Create or update jobs", True)
        paused = o3.checkbox("Create schedules paused", True)
        run_demo = st.checkbox("Run the demo loads after deploy", start == "Demo project",
                               disabled=start != "Demo project",
                               help="Starts the store_daily and files_daily jobs, so the dropped CSVs go through "
                                    "Bronze, data quality and Silver. Without this the files wait in landing until "
                                    "you press Run now on the Runs page.")
        emails = st.text_input("Failure e-mails (comma separated)", "")
        go = st.form_submit_button("Deploy", type="primary", disabled=bool(release.problems))

    if go:
        try:
            project = ProjectConfig(project_code=project_code.strip(), domain_code=domain_code.strip() or "default",
                                    env=env.strip() or "dev", catalog=catalog.strip() or None,
                                    schema_prefix=prefix.strip() or None, create_catalog=create_catalog,
                                    workspace_folder=folder.strip(), default_dq_mode=dq_mode,
                                    owner=owner.strip() or None, description=p0.description)
            bundle = bundle_from_project(project, base_bundle if import_config else None)
        except (ValidationError, ValueError) as exc:
            st.error(f"Check the project settings:\n\n{exc}")
            st.stop()
        n = Naming(project)
        paths = deploy_paths(project, release)
        st.caption(f"Schemas: {', '.join(n.schema(layer) for layer in LAYERS)} in {n.catalog}. Folder: {paths.folder}")
        results = []
        with st.status("Deploying...", expanded=True) as status:
            try:
                for step in deploy(conn.w, conn.executor(), release, bundle, import_config=import_config,
                                   deploy_jobs=make_jobs, schedule_paused=paused,
                                   run_demo=run_demo and make_jobs,
                                   notify_emails=[e.strip() for e in emails.split(",") if e.strip()]):
                    results.append(step)
                    icon = ":material/check_circle:" if step.ok else ":material/error:"
                    st.markdown(f"{icon} **{step.title}**: {step.detail}")
                    if not step.ok:
                        raise RuntimeError(step.detail)
                status.update(label="Deployed", state="complete", expanded=True)
                state.set_project(project)
                state.clear_cache()
            except Exception as exc:  # noqa: BLE001
                status.update(label="Deploy stopped", state="error", expanded=True)
                state.error_box(exc, "Deploy")
        jobs = next((s.data.get("jobs") for s in results if s.key == "jobs"), None)
        if jobs:
            host = conn.host
            st.dataframe(pd.DataFrame([{"job": j["name"], "load group": j["load_group"], "action": j["action"],
                                        "schedule": j.get("schedule") or "", "open": f"{host}/jobs/{j['job_id']}"}
                                       for j in jobs]),
                         hide_index=True, use_container_width=True,
                         column_config={"open": st.column_config.LinkColumn("Open", display_text="Open job")})
        if state.project() is not None and any(s.key == "jobs" for s in results):
            st.page_link("views/connections.py", label="Next: add or test a connection",
                         icon=":material/arrow_forward:")

# --------------------------------------------------------------------------------------------- open
with tab_open:
    st.caption("Point the app at a project that was deployed before, from this app or from the notebooks.")
    current = state.project()
    with st.form("open"):
        c1, c2, c3 = st.columns(3)
        o_catalog = c1.text_input("Catalog", current.resolved_catalog if current else "workspace")
        o_prefix = c2.text_input("Schema prefix", (current.schema_prefix or "") if current else "demo")
        o_code = c3.text_input("Project code", current.project_code if current else "demo")
        opened = st.form_submit_button("Open project", type="primary")
    if opened:
        try:
            probe = ProjectConfig(project_code=o_code.strip(), catalog=o_catalog.strip(),
                                  schema_prefix=o_prefix.strip() or None)
            found = Store(conn.executor(), probe).repo.get_project(probe.project_code)
            if found is None:
                st.warning(f"No project '{o_code}' in {Naming(probe).fq_table('meta', 'project')}. Deploy it first.")
            else:
                state.set_project(found)
                state.clear_cache()
                state.flash("success", f"Opened project {found.project_code}.")
                st.rerun()
        except Exception as exc:  # noqa: BLE001
            state.error_box(exc, "Opening the project")
    if current:
        st.markdown(f"Open now: **{current.project_code}** in `{current.resolved_catalog}`"
                    + (f" with prefix `{current.schema_prefix}`" if current.schema_prefix else ""))
