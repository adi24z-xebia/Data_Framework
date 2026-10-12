"""Streamlit panels shared by more than one page."""

from __future__ import annotations

from typing import Any

import streamlit as st

from mdif.config.models import DatasetConfig
from mdif_app import state
from mdif_app.deployer import DeployPaths, deploy_paths, missing_release
from mdif_app.loads import LOAD_MODES, ReleaseMissing, busy_groups, load_now
from mdif_app.release import find_release


def show_release_missing(message: str) -> None:
    st.error(message)
    st.page_link("views/deploy.py", label="Go to Deploy", icon=":material/rocket_launch:")


def release_ready(w: Any, paths: DeployPaths) -> bool:
    """False (after showing why, with a link to Deploy) when this app's wheel is not in the workspace yet:
    jobs created or reset now would point at a wheel that does not exist."""
    problem = missing_release(w, paths)
    if problem:
        show_release_missing(problem)
    return problem is None


def load_now_panel(conn: Any, store: Any, datasets: list[DatasetConfig], key: str,
                   preselect: list[str] | None = None) -> None:
    """Pick datasets (any load group) and a load mode, and start them now in the project's ad-hoc job."""
    active = [d for d in datasets if d.is_active]
    if not active:
        st.caption("No active dataset to load.")
        return
    by_id = {d.dataset_id: d for d in active}
    st.caption("Runs the chosen datasets now, whatever their load group, through the same Bronze → data quality "
               "→ Silver steps as a scheduled run. It shows on the Runs page as load group 'adhoc'.")
    picked = st.multiselect("Datasets", list(by_id), default=[p for p in (preselect or []) if p in by_id],
                            format_func=lambda i: f"{i}  ({by_id[i].load_group_code})", key=f"{key}_ds")
    c1, c2, c3 = st.columns([2, 1, 1])
    mode = c1.selectbox("Load mode", list(LOAD_MODES), format_func=LOAD_MODES.get, key=f"{key}_mode")
    r_from = r_to = None
    if mode == "reload":
        r_from = c2.date_input("Reload from", value=None, key=f"{key}_from")
        r_to = c3.date_input("Reload to (exclusive)", value=None, key=f"{key}_to")
    elif mode == "full":
        c2.caption("Full reloads every row of the source and overwrites per each dataset's write mode.")

    chosen = [by_id[i] for i in picked]
    busy = {}
    if chosen:
        try:
            busy = state.cached(f"ln_busy_{key}_{','.join(sorted(picked))}",
                                lambda: busy_groups(conn.w, store.project, chosen), ttl=30)
        except Exception:  # noqa: BLE001 - the check is advisory; the job queue still serialises runs
            busy = {}
    anyway = True
    if busy:
        st.warning("These load groups are running right now: " + "; ".join(f"{g} ({', '.join(ids)})"
                   for g, ids in busy.items()) + ". Loading the same datasets at the same time can conflict on "
                   "the Delta tables.")
        anyway = st.checkbox("Load anyway", False, key=f"{key}_anyway")
    if st.button("Load now", type="primary", icon=":material/bolt:", disabled=not picked or not anyway,
                 key=f"{key}_go"):
        try:
            res = load_now(conn.w, store.project, picked, mode, r_from, r_to,
                           paths=deploy_paths(store.project, find_release()))
            state.clear_cache("rn_")
            state.clear_cache("ln_")
            state.flash("success", f"Loading {', '.join(res.datasets)} ({mode})"
                        + (" — created the on-demand job" if res.created_job else "")
                        + f": [open run {res.run_id}]({res.url})")
            st.rerun()
        except ReleaseMissing as exc:
            show_release_missing(str(exc))
        except ValueError as exc:
            st.error(str(exc))
        except Exception as exc:  # noqa: BLE001
            state.error_box(exc, "Starting the load")
