-- V002 run logs and state (schema <prefix>_logs). All append-only event tables:
--   * a run writes a 'Running' event when it starts and a final event when it ends,
--   * the vw_*_latest views (V004) pick the latest event per id,
--   * blind appends never conflict, so parallel for_each tasks need no locks
--     (MOHESR needed per-table locks + 10-attempt retries for its identity-column facts).
-- event_seq orders events of one run: 0 = start, 1 = finish, 2 = sweep by the finaliser.

CREATE TABLE IF NOT EXISTS ${logs}.batch_run (
  event_id              STRING NOT NULL,
  event_seq             INT,
  event_ts              TIMESTAMP,
  batch_id              STRING NOT NULL,
  project_code          STRING,
  load_group_code       STRING,
  load_mode             STRING,
  triggered_by          STRING,
  job_id                STRING,
  job_run_id            STRING,
  status                STRING,
  started_at            TIMESTAMP,
  ended_at              TIMESTAMP,
  duration_sec          BIGINT,
  datasets_total        INT,
  datasets_succeeded    INT,
  datasets_failed       INT,
  datasets_skipped      INT,
  datasets_failed_dq    INT,
  parameters            STRING COMMENT 'JSON of run parameters',
  message               STRING
) USING DELTA
CLUSTER BY (batch_id)
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
COMMENT 'mdif: batch lifecycle events; replaces MOHESR md_batch_run';

CREATE TABLE IF NOT EXISTS ${logs}.execution_log (
  event_id              STRING NOT NULL,
  event_seq             INT,
  event_ts              TIMESTAMP,
  execution_id          STRING NOT NULL,
  batch_id              STRING,
  project_code          STRING,
  dataset_id            STRING,
  attempt               INT,
  stage                 STRING COMMENT 'extract | load | dq | stream',
  status                STRING,
  effective_load_type   STRING,
  write_mode            STRING,
  rows_read             BIGINT,
  rows_written          BIGINT,
  rows_updated          BIGINT,
  rows_deleted          BIGINT,
  watermark_from        STRING,
  watermark_to          STRING,
  resolved_database     STRING,
  landing_path          STRING,
  target_table          STRING,
  started_at            TIMESTAMP,
  ended_at              TIMESTAMP,
  duration_sec          BIGINT,
  error_category        STRING,
  error_message         STRING,
  error_stack           STRING,
  job_run_id            STRING,
  task_run_id           STRING,
  details               STRING COMMENT 'JSON: delta operation metrics, drift summary, connector stats'
) USING DELTA
CLUSTER BY (batch_id, dataset_id)
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
COMMENT 'mdif: per-dataset attempt events; replaces MOHESR md_execution_log + bronze_ingestion_logs';

CREATE TABLE IF NOT EXISTS ${logs}.watermark_history (
  event_id              STRING NOT NULL,
  project_code          STRING,
  dataset_id            STRING NOT NULL,
  resolved_database     STRING,
  watermark_value       STRING,
  watermark_type        STRING,
  execution_id          STRING,
  batch_id              STRING,
  recorded_at           TIMESTAMP
) USING DELTA
CLUSTER BY (dataset_id)
COMMENT 'mdif: committed watermarks; written only after a successful Bronze write';

CREATE TABLE IF NOT EXISTS ${logs}.schema_change_log (
  event_id              STRING NOT NULL,
  project_code          STRING,
  dataset_id            STRING,
  execution_id          STRING,
  table_name            STRING,
  change_type           STRING COMMENT 'added | removed | type_changed',
  column_name           STRING,
  old_type              STRING,
  new_type              STRING,
  action_taken          STRING,
  detected_at           TIMESTAMP
) USING DELTA
CLUSTER BY (dataset_id)
COMMENT 'mdif: schema drift detected on load';

CREATE TABLE IF NOT EXISTS ${logs}.connection_test_log (
  event_id              STRING NOT NULL,
  project_code          STRING,
  connection_id         STRING,
  operation             STRING COMMENT 'test | discover | preview | infer_schema',
  status                STRING,
  latency_ms            BIGINT,
  message               STRING,
  details               STRING,
  tested_by             STRING,
  tested_at             TIMESTAMP,
  job_run_id            STRING
) USING DELTA
CLUSTER BY (connection_id)
COMMENT 'mdif: connection tests and discovery calls run from serverless';
