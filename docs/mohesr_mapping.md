# MOHESR → mdif mapping

Where each MOHESR object went. "Phase" is the roadmap phase that ports it.

| MOHESR object | What it did | mdif replacement | Phase |
| --- | --- | --- | --- |
| `dbo.md_source` | Source endpoints (linked servers, dynamic CHEDS DB) | `meta.connection` (`ConnectionConfig`) | 1 ✅ |
| `dbo.md_sink` | ADLS landing path template + file format | `Naming.landing_slice_path`, `DatasetConfig.landing_format` | 1 ✅ |
| `dbo.md_table_ingestion` (1,498 rows) | Per-table load config | `meta.dataset` (`DatasetConfig`) | 1 ✅ |
| `dbo.md_source_system_override` | Source system by schema | `meta.source_system_override` | 1 ✅ |
| `dbo.md_batch_run` | Batch status | `logs.batch_run` events + `logs.vw_batch_run_latest` | 1 ✅ |
| `dbo.md_execution_log`, `dbo.bronze_ingestion_logs` | Per-table attempt log | `logs.execution_log` events + `logs.vw_execution_latest` | 1 ✅ |
| `usp_log_execution` | Insert Running row | `RunLogger.start_execution` | 1 ✅ |
| `usp_complete_execution` | Final status + error category | `ExecutionContext.succeed/skip/fail` + `error_classifier` | 1 ✅ |
| `usp_complete_batch` | Orphan sweep + status roll-up | `RunLogger.finalize_batch` | 1 ✅ |
| `usp_get_current_watermark` | Last successful watermark | `RunLogger.current_watermark`, `logs.vw_watermark_current` | 1 ✅ |
| `usp_get_failed_tables_for_retry` | Retry candidates | `logs.vw_failed_for_retry`, `load_mode=retry` | 3 ✅ |
| `usp_get_tables_to_alert` | Alert list | `logs.vw_alerts` + `batch_finalize` + job failure e-mail | 3 ✅ |
| `usp_get_tables_to_process` | Eligibility + write-mode rules | `engine.planner.plan_load` / `order_datasets` | 2 ✅ (rules), 3 (job) |
| `usp_build_source_query` | Query + watermark predicate | `connectors.jdbc.dialects.build_source_query` | 2 ✅ |
| `usp_check_dynamic_scope`, CHEDS resolve | Dynamic DB resolution | `JdbcConnector.resolve_database` | 2 ✅ (code), 3 (tested) |
| `adhoc_full_reload_all_tables.sql` | Force full reload | `load_mode=full` parameter | 2 ✅ |
| ADF `master.json` × 5, `child.json` × 5 | Per-source orchestration | One `mdif_<project>_batch_<load_group>` job with `for_each` | 3 ✅ |
| `nb_ingest_from_adls_to_bronze` | Landing → Bronze with 4 write modes | `engine.ingest` + `engine.writer` + `engine.landing` | 2 ✅ |
| `util_config.Config` / `get_catalog_name` | Hard-coded catalogs per env | `ProjectConfig` + `Naming` | 1 ✅ |
| `nb_dq_setup` | DQ DDL | migration `V003__dq_tables.sql` (+ DQX `dqx_checks` table) | 1 ✅ |
| `dq_rule_definitions` seed | Rule library | `dq/seeds/rule_definitions.csv` (core) + `packs/mohesr/` | 1 ✅ |
| `nb_dq_shared.build_check_v2` | Mapping row → DQX check | `dq.check_builder.build_checks` | 4 ✅ |
| `nb_dq_custom_checks` | 30+ custom checks | `dq.custom_checks` (13 core ✅) + `packs/mohesr` (to port) | 4 |
| `nb_dq_inline.dq_get_valid_df` | Quarantine split, fail-open | `dq.runner.DQRunner` with `dq_mode` + `dq_failure_policy` | 4 ✅ |
| `nb_dq_apply.write_dq_facts_v2` | DQ facts with identity keys + locks | `dq.check_result` / `failure_sample` / `dq_run_log`, append-only | 4 ✅ |
| `nb_dq_apply.retry_concurrent` | Delta concurrency retry | `utils.retry.with_retry` | 1 ✅ |
| `RUNBOOK.md` scenario table | Operator how-to | `docs/runbook.md` (generated per project) | 7 |
