# mdif — Metadata-Driven Ingestion Framework for Databricks

Source → connector → landing table → Bronze → DQX → Silver / quarantine, driven by metadata tables,
logged end to end, deployable to any workspace from a browser.

## Control-plane app (recommended)
The app carries the whole framework and deploys it into any workspace from a browser.

- **Hosted on Render:** push this repo to GitHub, then in Render choose **New → Blueprint** and pick the repo.
  `render.yaml` builds the `Dockerfile`; open `https://<name>.onrender.com`.
- **Locally:** `pip install -e ".[app]" && make app` (or `docker build -t mdif-app . && docker run -p 8501:8501 mdif-app`).
- **As a Databricks App:** `make app-bundle`, then deploy the `app/` folder (see `app/app.yaml`).

The demo project needs nothing outside Databricks: Deploy creates a demo ERP source (`<catalog>.mdif_demo_erp`)
and drops a sample file, so you can run `erp_hourly` and `files_daily` straight away; the Runs page has
buttons to change the demo source and drop the next file.

In the app: Connect (workspace URL + personal access token, then a SQL warehouse) → Deploy (demo project,
your YAML, or empty) → Connections (save + test from Databricks) → Datasets (discover + add) → Data quality
→ Runs → Monitor.

## Quick start with notebooks only (Free Edition)
1. **Spike:** import `notebooks/99_free_edition_spike.py`, run it on serverless, keep the summary.
2. **Build:** `pip install build && python -m build --wheel` → `dist/mdif-0.1.0-py3-none-any.whl`.
3. **Upload:** put the wheel in a Volume (or workspace folder) and `demo/project.yaml` in
   `/Workspace/Shared/mdif/demo/project.yaml`.
4. **Bootstrap:** import `notebooks/00_bootstrap.py`, set `wheel_path`, run all. You get schemas
   `demo_meta`, `demo_logs`, `demo_landing`, `demo_bronze`, `demo_dq`, `demo_quarantine`, `demo_silver` in the
   `workspace` catalog, Volumes, 20 tables and 8 views, the project row, the rule library and the demo datasets.

Or with the Databricks CLI: `databricks bundle deploy -t dev && databricks bundle run -t dev mdif_bootstrap`.

## Develop
```
pip install -e ".[dev]"
make test       # 150+ tests: engine on local PySpark, DQ on real DQX, app pages under AppTest
make validate   # checks demo/project.yaml and prints the Bronze table names
```
See `CLAUDE.md` for the rules of the codebase and `docs/mohesr_mapping.md` for what came from MOHESR.
