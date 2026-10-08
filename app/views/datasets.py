import pandas as pd
import streamlit as st
from pydantic import ValidationError

from mdif.config.enums import (
    TABLE_CONNECTORS,
    ConnectorType,
    DQFailurePolicy,
    DQMode,
    LoadType,
    SchemaDriftAction,
    SilverLoadType,
    WatermarkType,
    WriteMode,
)
from mdif.config.models import DatasetConfig, LoadGroup, SourceSystem, to_slug
from mdif_app import state, theme
from mdif_app.deployer import list_volume_files, upload_files
from mdif_app.ops import run_operation

theme.header("Datasets", "The tables and files to load. Discover tables from a connection, pick the ones you want, "
                         "and set how each one loads.")
conn = state.require_warehouse()
store = state.require_store()
code = store.code

try:
    datasets = state.cached(f"ds_list_{code}", store.datasets)
    connections = state.cached(f"cn_list_{code}", store.connections)
    groups = state.cached(f"ds_groups_{code}", store.load_groups)
    systems = state.cached(f"ds_systems_{code}", store.source_systems)
except Exception as exc:  # noqa: BLE001
    state.error_box(exc, "Reading datasets")
    st.stop()

group_codes = [g.load_group_code for g in groups] or ["default"]
system_codes = [s.source_system_code for s in systems]


def _csv(text: str) -> list[str]:
    return [x.strip() for x in str(text or "").split(",") if x.strip()]


def _ensure_systems(codes: set[str]) -> None:
    new = [SourceSystem(project_code=code, source_system_code=c, name=c) for c in sorted(codes - set(system_codes))]
    if new:
        store.save("source_system", new)


if datasets:
    st.dataframe(pd.DataFrame([{
        "dataset": d.dataset_id, "connection": d.connection_id, "source": ".".join(x for x in (d.source_schema,
                                                                                              d.source_object) if x),
        "load": str(d.load_type), "write": str(d.write_mode), "keys": ", ".join(d.primary_keys),
        "watermark": d.watermark_column or "", "group": d.load_group_code, "bronze table": d.target_table,
        "silver": str(d.silver_load_type or d.write_mode),
        "quality": str(d.effective_dq_mode(store.project)), "active": d.is_active} for d in datasets]),
        hide_index=True, use_container_width=True)
else:
    st.caption("No datasets yet.")

tab_disc, tab_file, tab_edit, tab_groups = st.tabs(["Discover tables", "Add a file dataset", "Edit a dataset",
                                                    "Load groups"])

# ---------------------------------------------------------------------------------------------- discover
with tab_disc:
    db_conns = [c for c in connections if c.connector_type in TABLE_CONNECTORS and c.is_active]
    if not db_conns:
        st.info("Add a database connection first.")
        st.page_link("views/connections.py", label="Go to Connections", icon=":material/cable:")
    else:
        c1, c2 = st.columns([2, 1])
        cid = c1.selectbox("Connection", [c.connection_id for c in db_conns], key="disc_conn")
        pattern = c2.text_input("Schemas like", "", help="SQL LIKE pattern, e.g. sales% . Empty lists all schemas.")
        if st.button("Discover tables", type="primary"):
            with st.status("Listing tables from Databricks serverless...", expanded=False) as s:
                try:
                    out = run_operation(conn.w, store.project, "discover", cid, pattern=pattern,
                                        on_status=lambda m: s.update(label=f"Discovering: {m}"))
                    if not out.get("ok"):
                        s.update(label="Discovery failed", state="error")
                        st.error(out.get("message"))
                    else:
                        state.remember(f"disc_{cid}", out.get("data") or [])
                        s.update(label=out.get("message"), state="complete")
                except Exception as exc:  # noqa: BLE001
                    s.update(label="Discovery could not run", state="error")
                    state.error_box(exc, "Discovering tables")
        found = state.recall(f"disc_{cid}")
        if found:
            existing = {(d.connection_id, (d.source_schema or "").lower(), d.source_object.lower()) for d in datasets}
            default_system = system_codes[0] if system_codes else to_slug(cid)
            rows = []
            for o in found:
                wm = o.get("suggested_watermark")
                rows.append({
                    "add": False, "schema": o.get("schema"), "table": o["name"], "columns": len(o.get("columns") or []),
                    "primary keys": ", ".join(o.get("primary_keys") or []), "watermark": wm or "",
                    "load type": "INCREMENTAL" if wm else "FULL",
                    "dataset id": to_slug(f"{default_system}_{o['name']}"), "source system": default_system,
                    "group": group_codes[0],
                    "already added": (cid, (o.get("schema") or "").lower(), o["name"].lower()) in existing})
            edited = st.data_editor(
                pd.DataFrame(rows), hide_index=True, use_container_width=True, key=f"disc_editor_{cid}",
                disabled=["schema", "table", "columns", "already added"],
                column_config={
                    "add": st.column_config.CheckboxColumn("Add"),
                    "load type": st.column_config.SelectboxColumn("Load type", options=["FULL", "INCREMENTAL"]),
                    "group": st.column_config.SelectboxColumn("Load group", options=group_codes),
                    "watermark": st.column_config.TextColumn("Watermark column",
                                                             help="Change-tracking column for INCREMENTAL loads."),
                })
            picked = edited[edited["add"]]
            st.caption(f"{len(picked)} table(s) selected.")
            if st.button("Add selected tables", type="primary", disabled=picked.empty):
                new, errors = [], []
                conn_cfg = next(c for c in db_conns if c.connection_id == cid)
                for _, r in picked.iterrows():
                    wm_type = WatermarkType.ROWVERSION if (conn_cfg.connector_type == ConnectorType.SQLSERVER and
                        any(c["name"] == r["watermark"] and str(c["data_type"]).lower() in ("timestamp", "rowversion")
                            for o in found if o["name"] == r["table"] for c in o.get("columns", []))) else None
                    try:
                        new.append(DatasetConfig(
                            project_code=code, dataset_id=to_slug(r["dataset id"]),
                            source_system_code=to_slug(r["source system"]), connection_id=cid,
                            load_group_code=r["group"], source_schema=r["schema"] or None, source_object=r["table"],
                            load_type=r["load type"], primary_keys=_csv(r["primary keys"]),
                            watermark_column=(r["watermark"] or None) if r["load type"] == "INCREMENTAL" else None,
                            watermark_type=wm_type))
                    except ValidationError as exc:
                        errors.append(f"{r['table']}: {exc.errors()[0]['msg']}")
                if errors:
                    st.error("Fix these rows:\n\n" + "\n".join(f"- {e}" for e in errors))
                else:
                    try:
                        _ensure_systems({d.source_system_code for d in new})
                        res = store.save("dataset", new)
                        state.clear_cache("ds_")
                        state.clear_cache("ov_")
                        state.flash("success", f"Added {res.inserted} and updated {res.updated} dataset(s). "
                                               "Set quality rules next, then run the load group.")
                        st.rerun()
                    except Exception as exc:  # noqa: BLE001
                        state.error_box(exc, "Saving datasets")
            with st.expander("Preview rows of a table"):
                tbl = st.selectbox("Table", [f"{o.get('schema')}.{o['name']}" for o in found], key="prev_tbl")
                if st.button("Preview 20 rows"):
                    schema, name = tbl.split(".", 1)
                    with st.spinner("Reading from Databricks serverless..."):
                        try:
                            out = run_operation(conn.w, store.project, "preview", cid, source_schema=schema,
                                                source_object=name)
                            data = out.get("data") or {}
                            if out.get("ok"):
                                st.dataframe(pd.DataFrame(data.get("rows") or []), use_container_width=True)
                            else:
                                st.error(out.get("message"))
                        except Exception as exc:  # noqa: BLE001
                            state.error_box(exc, "Previewing the table")

# ---------------------------------------------------------------------------------------------- files
with tab_file:
    file_conns = [c for c in connections if c.connector_type == ConnectorType.FILES and c.is_active]
    if not file_conns:
        st.info("Add a 'File drops' connection first.")
    else:
        with st.form("file_ds"):
            c1, c2, c3 = st.columns(3)
            fcid = c1.selectbox("Connection", [c.connection_id for c in file_conns])
            fsys = c2.text_input("Source system", system_codes[0] if system_codes else "files")
            fobj = c3.text_input("Object name", "", help="e.g. prices. Files go to .../<source system>/<object>/incoming/")
            c4, c5, c6 = st.columns(3)
            fmt = c4.selectbox("Format", ["csv", "json", "parquet", "avro", "orc", "text", "xml"])
            header = c5.checkbox("CSV has a header row", True)
            fload = c6.selectbox("Load", ["INCREMENTAL", "FULL"],
                                 help="INCREMENTAL loads only new files (Auto Loader); FULL re-reads every file.")
            hints = st.text_input("Column type hints (optional)", "", help="e.g. price DECIMAL(18,2), qty INT")
            fgroup = st.selectbox("Load group", group_codes)
            add_file = st.form_submit_button("Add file dataset", type="primary")
        if add_file:
            try:
                opts = {"format": fmt, **({"header": header} if fmt == "csv" else {}), "inferColumnTypes": True,
                        **({"schemaHints": hints} if hints.strip() else {})}
                d = DatasetConfig(project_code=code, dataset_id=to_slug(f"{fsys}_{fobj}"), source_system_code=to_slug(fsys),
                                  connection_id=fcid, load_group_code=fgroup, source_object=to_slug(fobj),
                                  load_type=fload, watermark_column="_file_modification_time" if fload == "INCREMENTAL"
                                  else None, connector_options=opts)
                _ensure_systems({d.source_system_code})
                store.save("dataset", [d])
                state.clear_cache("ds_")
                st.success(f"Added {d.dataset_id}. Drop files into:")
                st.code(store.n.landing_incoming_path(d), language=None)
            except ValidationError as exc:
                st.error(f"Check the settings:\n\n{exc}")
            except Exception as exc:  # noqa: BLE001
                state.error_box(exc, "Adding the file dataset")

    file_ds = [d for d in datasets if d.connection_id in {c.connection_id for c in file_conns}]
    if file_ds:
        st.divider()
        st.markdown("**Drop files into a file dataset**")
        st.caption("Uploads go to the dataset's incoming folder in the landing Volume; the next load picks up "
                   "only files it has not seen before.")
        pick = st.selectbox("Dataset", [d.dataset_id for d in file_ds], key="drop_ds")
        target = store.n.landing_incoming_path(next(d for d in file_ds if d.dataset_id == pick))
        st.code(target, language=None)
        present = list_volume_files(conn.w, target)
        st.caption(f"{len(present)} file(s) there now" + (f": {', '.join(sorted(present)[:8])}" if present else "."))
        ups = st.file_uploader("Files", accept_multiple_files=True, key=f"drop_files_{pick}")
        if ups and st.button("Upload files", type="primary", key=f"drop_go_{pick}"):
            try:
                names = upload_files(conn.w, target, [(u.name, u.getvalue()) for u in ups])
                state.flash("success", f"Uploaded {', '.join(names)}. Run the dataset's load group to load them.")
                st.rerun()
            except Exception as exc:  # noqa: BLE001
                state.error_box(exc, "Uploading files")

# ---------------------------------------------------------------------------------------------- edit
with tab_edit:
    if not datasets:
        st.caption("Nothing to edit yet.")
    else:
        by_id = {d.dataset_id: d for d in datasets}
        did = st.selectbox("Dataset", list(by_id), key="edit_ds")
        d = by_id[did]
        with st.form(f"edit_{did}"):
            c1, c2, c3 = st.columns(3)
            load_type = c1.selectbox("Load type", [t.value for t in LoadType], index=[t.value for t in LoadType].index(str(d.load_type)))
            write_mode = c2.selectbox("Write mode", [m.value for m in WriteMode],
                                      index=[m.value for m in WriteMode].index(str(d.write_mode)))
            group = c3.selectbox("Load group", group_codes, index=group_codes.index(d.load_group_code)
                                 if d.load_group_code in group_codes else 0)
            c4, c5, c6 = st.columns(3)
            pks = c4.text_input("Primary keys (comma)", ", ".join(d.primary_keys))
            wm = c5.text_input("Watermark column", d.watermark_column or "")
            wm2 = c6.text_input("Secondary watermark", d.watermark_column_secondary or "",
                                help="Used when the first is NULL: COALESCE(first, second).")
            c7, c8, c9 = st.columns(3)
            wm_types = ["", *[t.value for t in WatermarkType]]
            wm_type = c7.selectbox("Watermark type", wm_types, index=wm_types.index(str(d.watermark_type or "")))
            lookback = c8.number_input("Look-back minutes", value=int(d.lookback_minutes), min_value=0, step=1)
            drift = c9.selectbox("When the source schema changes", [a.value for a in SchemaDriftAction],
                                 index=[a.value for a in SchemaDriftAction].index(str(d.schema_drift_action)))
            c10, c11, c12 = st.columns(3)
            priority = c10.number_input("Priority (1 runs first)", 1, 5, int(d.priority))
            seq = c11.number_input("Load sequence", value=int(d.load_sequence), step=10)
            retries = c12.number_input("Max retries", 0, 10, int(d.max_retries))
            st.markdown("**Silver**")
            s1, s2, s3 = st.columns(3)
            silver_types = ["(same as Bronze)", *[t.value for t in SilverLoadType]]
            silver_type = s1.selectbox("Silver load type", silver_types,
                                       index=silver_types.index(str(d.silver_load_type)) if d.silver_load_type else 0,
                                       help="scd1 = latest version per key; scd2 = keep history with "
                                            "_valid_from / _valid_to / _is_current.")
            silver_keys = s2.text_input("Silver keys (comma)", ", ".join(d.silver_keys),
                                        help="Empty = primary keys (after column renames).")
            track = s3.text_input("SCD2 change columns (comma)", ", ".join(d.scd2_track_columns),
                                  help="scd2 only. A new version is kept when one of these changes; empty = any column.")
            st.markdown("**Data quality**")
            q1, q2, q3 = st.columns(3)
            modes = ["(project default)", *[m.value for m in DQMode]]
            dq_mode = q1.selectbox("Mode", modes, index=modes.index(str(d.dq_mode)) if d.dq_mode else 0)
            policy = q2.selectbox("If the DQ engine fails", [p.value for p in DQFailurePolicy],
                                  index=[p.value for p in DQFailurePolicy].index(str(d.dq_failure_policy)))
            thr = q3.number_input("Fail the dataset above this % of error rows", 0.0, 100.0,
                                  float(d.dq_error_threshold_pct) if d.dq_error_threshold_pct is not None else 100.0)
            o1, o2, o3 = st.columns(3)
            alert = o1.checkbox("Alert on failure", d.alert_on_failure)
            force = o2.checkbox("Force a full load next run", d.force_full_load)
            active = o3.checkbox("Active", d.is_active)
            sla = st.number_input("SLA minutes (0 = none)", value=int(d.sla_minutes or 0), min_value=0, step=15)
            saved = st.form_submit_button("Save dataset", type="primary")
        if saved:
            try:
                data = d.model_dump()
                data.update(load_type=load_type, write_mode=write_mode, load_group_code=group,
                            primary_keys=_csv(pks), watermark_column=wm or None,
                            watermark_column_secondary=wm2 or None, watermark_type=wm_type or None,
                            lookback_minutes=int(lookback), schema_drift_action=drift, priority=int(priority),
                            load_sequence=int(seq), max_retries=int(retries),
                            silver_load_type=None if silver_type == "(same as Bronze)" else silver_type,
                            silver_keys=_csv(silver_keys), scd2_track_columns=_csv(track),
                            dq_mode=None if dq_mode == "(project default)" else dq_mode, dq_failure_policy=policy,
                            dq_error_threshold_pct=None if thr >= 100 else float(thr), alert_on_failure=alert,
                            force_full_load=force, is_active=active, sla_minutes=int(sla) or None)
                res = store.save("dataset", [DatasetConfig(**data)])
                state.clear_cache("ds_")
                state.flash("success", f"Saved {did}" + ("" if res.updated else " (no changes)") + ".")
                st.rerun()
            except ValidationError as exc:
                st.error(f"Check the settings:\n\n{exc}")
            except Exception as exc:  # noqa: BLE001
                state.error_box(exc, "Saving the dataset")

# ---------------------------------------------------------------------------------------------- groups
with tab_groups:
    st.caption("A load group is one job: its datasets run together, in parallel up to the concurrency. "
               "After changing groups, use 'Update jobs' on the Runs page.")
    if groups:
        st.dataframe(pd.DataFrame([{"group": g.load_group_code, "schedule (Quartz cron)": g.cron or "",
                                    "timezone": g.timezone, "parallel datasets": g.max_concurrency,
                                    "active": g.is_active} for g in groups]), hide_index=True, use_container_width=True)
    with st.form("group"):
        c1, c2, c3, c4 = st.columns(4)
        gcode = c1.text_input("Group code", "")
        cron = c2.text_input("Schedule", "", help="Quartz cron, e.g. 0 0 * * * ?  for hourly. Empty = no schedule.")
        tz = c3.text_input("Timezone", "UTC")
        conc = c4.number_input("Parallel datasets", 1, 50, 4)
        add_group = st.form_submit_button("Save load group")
    if add_group:
        try:
            store.save("load_group", [LoadGroup(project_code=code, load_group_code=to_slug(gcode), cron=cron or None,
                                                timezone=tz or "UTC", max_concurrency=int(conc))])
            state.clear_cache("ds_")
            state.flash("success", f"Saved load group {to_slug(gcode)}.")
            st.rerun()
        except ValidationError as exc:
            st.error(f"Check the group:\n\n{exc}")
        except Exception as exc:  # noqa: BLE001
            state.error_box(exc, "Saving the load group")
