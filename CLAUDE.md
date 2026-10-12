# CLAUDE.md — mdif (Metadata-Driven Ingestion Framework)

Read this before changing code. The plan lives in the "Metadata-Driven Ingestion Framework — Plan" doc;
MOHESR is the reference implementation (see `docs/mohesr_mapping.md`).

## What mdif is
One engine, configured by rows in Unity Catalog metadata tables, that moves data:
source → **connector** → **landing table** (`landing.<table>`, every raw extract) → **Bronze** → **DQX** →
`silver.<table>` (valid or flagged rows) + `quarantine.<table>_quarantine` (failed rows, quarantine mode only),
logging every step to `logs` and `dq` tables. A Streamlit app (hosted on Render) deploys and drives it.

## Schemas (per project; with schema_prefix p they are p_meta, p_logs, ...)
| Layer | Holds |
|---|---|
| meta | project, source_system, connection, source_system_override, load_group, dataset, dataset_column, config_audit, _schema_version; Volumes framework (wheel, YAML, ops output), checkpoints |
| logs | batch_run, execution_log, watermark_history, schema_change_log, connection_test_log; vw_* views |
| landing | one Delta table per dataset (`_landing_execution_id`, `_landing_batch_id`, `_landed_at`); Volume raw (file drops) |
| bronze / silver / quarantine | per dataset |
| dq | rule_definition, rule_mapping, **dqx_checks** (DQX TableChecksStorageConfig table), custom_check, dq_run_log, check_result, failure_sample, vw_dq_scorecard |

## Status
- Phase 0 (spike): passed on Free Edition 2026-10-05 — serverless Spark 4.2, UC (schemas, Volumes,
  clustered Delta, QUALIFY views), secret scopes, CREATE CONNECTION, open egress (pypi, github,
  login.microsoftonline.com), DQX 0.15.0, Python DataSource API. SQL Server / Event Hubs not yet tested.
- Phase 1 (foundation): done — config models, naming, migrations V001–V004, executors, repository,
  run logger, error classifier, bootstrap, CLI, demo YAML. Bootstrapped in workspace.demo_* schemas.
- Phase 2 (batch ingestion): done in code — BaseConnector + registry, JDBC connector (SQL Server,
  Postgres/Lakebase, MySQL) with dialect query builder, files connector (Auto Loader), landing writer
  + manifest, schema drift policy, audit columns + _record_hash, Delta writer (4 modes + streaming
  availableNow), planner, Ingestor with retries, runner, notebook 10_run_load.
  Verified on Free Edition with the files connector (2026-10-06); SQL Server not yet (no Azure SQL).
- Phase 3 (orchestration): done in code — engine.orchestration (batch_start / process_dataset /
  batch_finalize, retry mode), deploy.jobs (one serverless job per load group: batch_start -> for_each
  process_dataset -> batch_finalize run_if ALL_DONE), notebooks 20/21/22 + 30_deploy_jobs.
- Phase 4 (DQX): done in code — dq.check_builder (MOHESR build_check_v2 port), dq.custom_checks (13 core
  checks), dq.runner (quarantine / flag / off, thresholds, fail_open / fail_closed, check_result,
  failure_sample, dq_run_log), engine.pipeline (ingest then DQ). Tested against real DQX 0.15 locally.
- Phases 3-4 verified on Free Edition 2026-10-06 (jobs created and run; notebooks run).
- Phase 6 (control plane): done in code — app/ (Streamlit 1.50+): Overview (flow strip), Connect (URL + PAT
  or Databricks App identity, warehouse), Deploy (demo / YAML / empty; folder, catalog, prefix; idempotent),
  Connections (forms per type, secrets to scope, test on serverless via ops job + notebook 40),
  Datasets (discover / preview via ops job, bulk onboard, file datasets, edit, load groups), Data quality
  (mode, rule grid, DQX check preview), Runs (run now with parameters, update jobs, runs, batch drill-down),
  Monitor, Config and audit (YAML export / import). Dockerfile + render.yaml; app/app.yaml for Databricks Apps.
- 0.5.x: schemas meta / logs / landing (Delta tables) / dq (with DQX dqx_checks); uc_table connector; built-in
  demo data (mdif.demo + mdif/demo_data: seed.sql, changes.sql, sample CSVs) so the demo needs no external system.
- 0.5.2: retail store demo (load group store_daily: store_customers / store_products / store_orders CSVs,
  1,000+ rows, made by demo/generate_store_demo.py; demo_files: <folder>); landed file slices whose load
  failed are carried into the next run (engine.landing.stream_to_landing carry_over).
- 0.6.0 (WP1 of the Databricks metadata-driven ETL alignment): Silver layer config — V005 adds
  dataset.silver_load_type (append | overwrite | scd1 | scd2; NULL = Bronze write mode), silver_keys,
  scd2_track_columns; engine.transform applies dataset_column (cast + rename before DQ, mask_rule after DQ);
  writer.scd2_merge (close changed current versions, append new ones; _valid_from/_valid_to/_is_current);
  quarantine closes SCD2 versions of failing keys (writer.close_current). Demo: store_customers is SCD2.
  SCD2 Delta commits not yet verified on Databricks. Roadmap: WP2 gold layer, WP3 dataset dependencies,
  WP4 config CI/CD, WP5 vw_job_run_audit.
- 0.6.1: load group schedule picker (app/mdif_app/schedule.py: picks <-> Quartz, next runs, IANA zones), edit
  load groups incl. members, Load now (on-demand job mdif_<project>_adhoc, load group 'adhoc' reserved;
  app/mdif_app/loads.py + panels.py); Update jobs pauses inactive groups' schedules.
- Next: Phase 5 — Event Hubs stream connector (landing raw Delta -> Bronze), REST/OData connector with ERP
  presets. Then SQL Server end-to-end once Azure SQL is available.
- Deferred: detect_deletes, dynamic-database end-to-end test, MOHESR domain-pack check functions.

## Hard rules (Databricks Free Edition, serverless only)
- Serverless only. No cluster JARs, no init scripts. JDBC = bundled connectors (`sqlserver`, `postgresql`,
  `mysql`) or a UC JDBC connection with the driver JAR in a Volume. Kafka/Event Hubs = bundled `kafka`
  format with `kafkashaded.` JAAS class names.
- Never assume open egress. External hosts may be blocked; errors classify as NETWORK.
- Event Hubs needs a Standard-tier namespace (Kafka endpoint is not on Basic).
- No `%run` chains. Notebooks are thin entry points that import the `mdif` wheel.
- No hard-coded catalog or schema names. Every physical name comes from `mdif.config.naming.Naming`.
- Every identifier through `quote_ident` / `qualify`, every value through `sql_literal`. No f-string values in SQL.
- Every table touch goes through a `SqlExecutor` (Spark in jobs, warehouse in the app, recording in tests).
- Log tables (logs schema) are append-only event tables (start event + final event); state is read from `vw_*` views.
- DQ: rules are authored in dq.rule_mapping; every run compiles them, saves them to dq.dqx_checks through
  DQX's TableChecksStorageConfig (run_config_name = dataset_id), loads them back and applies what it loaded.
  Custom checks must be exposed to DQX's resolver (custom_checks.register_with_dqx) or DQX's table save rejects them.
- Bootstrap ends with verify(): every table, view and Volume the migrations define must exist, or it raises.
  Do not UPDATE log rows.
- Watermarks are appended to `logs.watermark_history` only after the Bronze write succeeded, never in reload mode.
- Secrets: only secret *key names* in metadata; values come from `dbutils.secrets` at runtime.

## Schema changes
- DDL lives only in `src/mdif/metadata/migrations/V###__name.sql`, templated with `${meta}`, `${logs}`, `${dq}`, ... .
- Never edit an applied migration; add `V00N__...sql`. The migrator flags checksum mismatches.
- Model fields must have matching columns (`tests/test_migrations.py::test_models_and_ddl_agree` enforces it).
- Statements are split on `;` outside quotes/comments; keep one statement per `;`.

## Layout
```
src/mdif/config      models.py (Pydantic contract = table columns), enums.py, naming.py
src/mdif/metadata    executor.py, migrator.py, repository.py, migrations/*.sql
src/mdif/logging     run_logger.py (batch/execution lifecycle), error_classifier.py
src/mdif/dq          models.py, check_builder.py, custom_checks.py (imports DQX), runner.py, seeds/
src/mdif/connectors  base.py (contract, registry, ReadRequest/ReadResult), files.py, uc_table.py,
                     jdbc/{dialects,connector}.py
src/mdif/demo.py     demo source seeding / changes / sample file drops (SQL + CSVs in src/mdif/demo_data/)
src/mdif/engine      planner.py, ingest.py (Ingestor), landing.py, drift.py, audit.py, writer.py, transform.py,
                     pipeline.py (ingest + DQ), orchestration.py (job tasks), runner.py (notebook batch)
src/mdif/deploy      jobs.py (Jobs API 2.2 specs + idempotent upsert, ops job, run helpers; notebook 30 + app)
app/                 Streamlit control plane: main.py (navigation), views/*.py (pages, thin),
                     mdif_app/ (release, workspace, deployer, ops, store, forms, state, theme), static/ fonts
src/mdif/utils       sql.py, retry.py
src/mdif/bootstrap.py, cli.py
notebooks/           00_bootstrap, 10_run_load, 20_batch_start, 21_process_dataset, 22_batch_finalize,
                     30_deploy_jobs, 40_connection_ops (app-triggered), 99_free_edition_spike
resources/           Asset Bundle job YAML
packs/mohesr/        MOHESR-specific DQ rules (Emirates ID, academic periods, ...)
demo/project.yaml    demo project: Azure SQL + Event Hubs + file drops
```

## Commands
```
pip install -e ".[dev]"      # or: pip install pydantic pyyaml pytest sqlglot
make test                    # unit tests, no Databricks needed
make validate                # validate demo/project.yaml
make wheel                   # dist/mdif-<version>-py3-none-any.whl
databricks bundle deploy -t dev && databricks bundle run -t dev mdif_bootstrap
```

## Conventions
- Python 3.10+, type hints, Pydantic v2, ruff line length 110.
- Statuses: Running, Succeeded, Failed, Skipped, Failed_DQ (enums.ExecutionStatus).
- Serverless is Spark Connect: no `sparkContext`, no `cache()/persist()`, `foreachBatch` functions run
  server-side (use only their arguments; no closures that mutate driver state), `_metadata.file_path`
  instead of `input_file_name()`, streaming trigger `availableNow` only.
- Tests: `tests/test_engine_spark.py` and `tests/test_dq_spark.py` run on local PySpark 4 (no Delta) and
  real DQX 0.15; Delta writes are faked there, so changes to `engine/writer.py` must also run on Databricks.
- `dq/custom_checks.py` must NOT use `from __future__ import annotations`: DQX validates arguments
  against the functions' runtime type hints.
- Serverless runs ANSI SQL: use try_cast for lenient conversions in checks and drift handling.
- Notebooks install `<wheel>[dq]` (mdif + pinned DQX); job tasks pass project_yaml + wheel_path as job params.
- Notebook displays: give spark.createDataFrame an explicit schema when a column can be None on every row.
- App: pages never talk to Databricks directly; they call mdif_app services. All warehouse SQL goes through
  Store / MetadataRepository. Tokens live only in st.session_state. Fonts come from theme.fontFaces in
  app/.streamlit/config.toml (a CSS font-family override breaks Streamlit's icon font).
- App tests: tests/app (services with a fake WorkspaceClient; every page under streamlit AppTest).
- Error categories and retryability: enums.ErrorCategory / RETRYABLE_CATEGORIES; keep V004's
  vw_failed_for_retry list in sync (a test checks it).
- New connector = subclass of `BaseConnector` (Phase 2) + `@register_connector`; its Pydantic options model
  drives the Streamlit form.
