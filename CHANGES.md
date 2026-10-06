# Changes

## 0.5.1 — the demo runs end to end inside Databricks

- New **Unity Catalog table connector** (`uc_table`): tables and views in another catalog or schema (shared data,
  Delta Sharing, foreign catalogs). Incremental reads with the same typed watermarks as JDBC; `source_query` may be
  Spark SQL with `${catalog}`. Discover works on it.
- **Demo ERP source in Databricks**: Deploy (and notebook 00) creates `<catalog>.mdif_demo_erp` with customers,
  products, 200 orders, 400 order lines and 150 invoices, including deliberate quality problems. The demo ERP
  datasets now read it through connection `erp_demo`; `erp_sql` (Azure SQL) stays defined but inactive.
- **Demo file drops**: Deploy drops the first partner price file into the landing Volume.
- Runs page, **Demo data**: "Simulate source changes" (updates and inserts in the demo source, for incremental
  merges) and "Drop the next demo file" (adds a column, for schema drift).
- Datasets page: **upload files** into any file dataset's incoming folder from the browser.
- Datasets on an **inactive connection are skipped** by loads (the Connections page promised this; now enforced).

### Upgrading from 0.5.0
Push the changed files, let Render rebuild, then Deploy again with the demo project (no SQL needed).

## 0.5.0 — schema layout, landing tables, DQX checks table

**Breaking: schema layout.** The single `ctl` schema is split into `meta` (metadata) and `logs` (run logs and
state). Existing deployments: drop the old `<prefix>_ctl` schema and run Deploy again (see below).

- `meta` schema: project, source systems, connections, load groups, datasets, dataset columns, config audit,
  migration history; Volumes `framework` and `checkpoints` move here.
- `logs` schema: batch_run, execution_log, watermark_history, schema_change_log, connection_test_log and the
  operational views.
- Landing is now **one Delta table per dataset** in the landing schema, holding every raw extract tagged with
  `_landing_execution_id`, `_landing_batch_id`, `_landed_at`. Bronze reads back exactly its slice. File drops
  land there too (Auto Loader → landing table → Bronze). `landing_format: parquet|json` keeps Volume files.
- DQ: new `dq.dqx_checks`, DQX's own checks table (`TableChecksStorageConfig`). Every DQ run saves the
  dataset's compiled checks there (`run_config_name` = dataset id), loads them back with DQX and applies them.
  Custom checks are registered with DQX so its table storage accepts them.
- DQ: `dq.custom_check` is now filled by bootstrap with the custom check functions the rule library uses.
- Bootstrap verifies that every table, view and Volume exists at the end and fails with the list of what is
  missing (it used to finish quietly).
- App: Overview and row counts include landing tables; Data quality shows the DQX checks table per dataset.

### Upgrading an existing 0.4 deployment
Run in the SQL editor (replace `framework` with your schema prefix):

    DROP SCHEMA IF EXISTS workspace.framework_ctl CASCADE;

Then in the app: Deploy (same project settings). It creates `framework_meta` and `framework_logs`, adds the
missing DQ tables, re-imports the project YAML, uploads the 0.5.0 wheel and updates every job.
