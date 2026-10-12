# Changes

## 0.6.1 — Load group scheduling, group editing and Load now

- **Schedule picker** (Datasets → Load groups): choose No schedule, Hourly, Daily, Weekly, Monthly or a custom
  Quartz cron. The picker has a time input, Mon–Sun day buttons, a day-of-month grid (1–31 and "Last day") and a
  searchable IANA timezone list.
  - It previews the summary in plain English, the generated cron, and the next 5 runs in that zone and in UTC.
    The preview follows daylight saving.
  - An existing cron is read back into the picker. A cron the picker can't express opens as "Custom",
    unchanged (`app/mdif_app/schedule.py`).
- **Edit a load group:** description, parallel datasets, stop on error and active.
  - Add datasets from other groups. A dataset belongs to one group, so adding moves it.
  - Untick datasets to move them to `default`, which has no job.
  - Edit priority and load sequence inside the group.
  - A group with active datasets cannot be deactivated.
  - After a save, an "Update job" button pushes the schedule and parallelism to the group's Lakeflow job.
- **Load now** (Datasets → Load now, and Runs → Ad-hoc load): run chosen datasets right away, whatever their
  group, as incremental, full or a reload window.
  - Runs go through the new on-demand job `mdif_<project>_adhoc` (`deploy.jobs.adhoc_job_spec`). It has the
    same batch_start → process_dataset → batch_finalize tasks, no schedule, and one queued run at a time.
  - Each run is a logged batch with load group `adhoc`.
  - Deploy and "Update jobs" create the job, and Load now creates it on first use when it is missing.
  - The app warns when a chosen dataset's own group job is running.
- **`load_group_code` `adhoc` is reserved** (`models.ADHOC_GROUP`).
- **"Update jobs" pauses the schedule of an inactive group's job**, keeping the job and its run history.
  Before 0.6.1 a deactivated group's job kept firing.
- **The app checks its wheel is in the workspace before it creates or resets a job.** This applies to Load now,
  Load groups → Update job and Runs → Update jobs. If the app is newer than the last deploy, it says
  "deploy the project again" and links to Deploy, instead of creating a job that fails while installing mdif.
- **Dependencies:** the app requires `tzdata`, so the timezone list also works on Windows and slim images.
  The `app` extra now requires Streamlit 1.50+.

## 0.6.0 — Silver layer config: SCD1 / SCD2 and column shaping

The first step in aligning mdif with Databricks' *Metadata-Driven ETL Framework* pattern. In that pattern, the
Silver control table has its own load type.

- **Silver load type per dataset** (migration V005, `meta.dataset`):
  - `silver_load_type`: `append`, `overwrite`, `scd1` or `scd2`. When it is empty, Silver follows the Bronze
    write mode of the run, which is the behaviour before 0.6.
  - `silver_keys`: defaults to `primary_keys`, after any column renames.
  - `scd2_track_columns`.
- **SCD Type 2 in Silver** (`writer.scd2_merge`):
  - Silver gets three columns: `_valid_from` (the row's Bronze `_ingested_at`), `_valid_to` and `_is_current`.
  - A key gets a new version only when its change hash differs from its current version. The hash is
    `_record_hash`, or `_scd_hash` over `scd2_track_columns`.
  - Each run adds at most one version per key: the latest row of the batch.
  - Keys missing from a batch keep their current version, so deletes are not detected yet.
  - In quarantine mode, a key that now fails DQ has its current version closed instead of deleted.
- **`meta.dataset_column` is applied** (`engine.transform`). Before 0.6 these rows were stored but never used.
  - Before DQ: `cast_type` (with `try_cast`, so a bad value becomes NULL) and `target_column` (rename). DQ
    rules and `silver_keys` use the new names.
  - After DQ: `mask_rule` (`hash`, `redact`, `null` or `last4`). DQ sees the real value; Silver, quarantine and
    `dq.failure_sample.record_json` get the masked one. DQX's own failure messages may still quote a value.
  - `cast_type` must be a simple Spark type, and `mask_rule` must be one of the four values above.
  - A project YAML may not map two columns of a dataset to the same name.
- **Demo:** `store_customers` is SCD2 on email, country, city and segment, and its phone number is masked to
  the last 4 digits.
- **App:** Datasets → Edit has a Silver section, and the dataset list shows the Silver load type.
- The DQ execution log's `write_mode` and `details` now record the Silver load type and the column shaping.

### Upgrading from 0.5.2
Deploy again (same catalog and prefix): V005 adds the three columns to `meta.dataset`. Existing datasets keep
their Silver behaviour.

When a dataset switches to `scd2`, its existing Silver table is adopted on the next run
(`writer.adopt_scd2_table`):
- The SCD2 columns are added, and the existing rows become current versions valid from their `_ingested_at`.
- With `scd2_track_columns`, the first run after the switch opens one new version per key, because the stored
  rows have no `_scd_hash` yet.

This applies to the demo's `store_customers`. Existing `dataset_column.mask_rule` values must be one of the
four rules.

## 0.5.2 — retail store demo (3 CSV datasets, 1,000+ rows each)

- **New demo load group `store_daily`**: three CSV file datasets that run the whole medallion flow
  (landing Volume → Auto Loader → landing table → Bronze merge → DQX → Silver / quarantine):
  `store_customers` (1,200 rows, quarantine), `store_products` (1,000 rows, flag mode), `store_orders`
  (5,000 rows, quarantine, lookups against the Bronze customers and products). 20 DQ rules with about 0.5–2% of
  rows hitting each one: emails, duplicates, unknown codes, negative or out-of-range numbers, cost above price,
  orphan keys, ship date before order date, future dates.
- Day-2 drops ("Drop the next demo file" on Runs): customer and product updates, 1,200 new orders and 300 order
  status changes; the orders file adds `coupon_code` (schema drift).
- `connector_options.demo_files` takes a folder name under `mdif/demo_data/files` (`true` still means
  `partner_prices`). The files are made by `demo/generate_store_demo.py` (deterministic).
- **Fix: file rows that landed but never reached Bronze are no longer lost.** Auto Loader's checkpoint marks a
  file done once it is in the landing table, so a run that failed after landing left those rows behind and every
  later run said "no new files". The next run now also loads every landed slice whose load never succeeded.
- Deploy's demo step says what to do next: the files are only in landing until a job runs (Runs → Run now).

### Upgrading from 0.5.1
Push, let Render rebuild, Deploy again with the demo project (same catalog and prefix), then Runs → Run now →
`store_daily`.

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
