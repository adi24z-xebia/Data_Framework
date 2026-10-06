-- V001 metadata tables (schema <prefix>_meta): the configuration that drives every run.
-- Column names match mdif.config.models field names one-to-one.
-- JSON-shaped fields (secret_keys, options, connector_options) are STRING holding JSON.

CREATE TABLE IF NOT EXISTS ${meta}.project (
  project_code          STRING NOT NULL,
  domain_code           STRING,
  env                   STRING,
  `catalog`             STRING,
  schema_prefix         STRING,
  create_catalog        BOOLEAN,
  workspace_folder      STRING,
  default_secret_scope  STRING,
  default_dq_mode       STRING,
  owner                 STRING,
  description           STRING,
  is_active             BOOLEAN,
  framework_version     STRING,
  config_version        INT,
  created_at            TIMESTAMP,
  created_by            STRING,
  updated_at            TIMESTAMP,
  updated_by            STRING
) USING DELTA
COMMENT 'mdif: one row per project';

CREATE TABLE IF NOT EXISTS ${meta}.source_system (
  project_code          STRING NOT NULL,
  source_system_code    STRING NOT NULL,
  name                  STRING,
  owner                 STRING,
  criticality           STRING,
  description           STRING,
  is_active             BOOLEAN,
  config_version        INT,
  created_at            TIMESTAMP,
  created_by            STRING,
  updated_at            TIMESTAMP,
  updated_by            STRING
) USING DELTA
COMMENT 'mdif: business source systems (MOHESR source_system_code)';

CREATE TABLE IF NOT EXISTS ${meta}.connection (
  project_code          STRING NOT NULL,
  connection_id         STRING NOT NULL,
  connector_type        STRING NOT NULL,
  display_name          STRING,
  host                  STRING,
  port                  INT,
  `database`            STRING,
  auth_type             STRING,
  secret_scope          STRING,
  secret_keys           STRING COMMENT 'JSON: logical name -> secret key. Never secret values.',
  uc_connection_name    STRING,
  options               STRING COMMENT 'JSON: connector-specific options',
  is_dynamic_database   BOOLEAN,
  database_name_pattern STRING,
  is_active             BOOLEAN,
  config_version        INT,
  created_at            TIMESTAMP,
  created_by            STRING,
  updated_at            TIMESTAMP,
  updated_by            STRING
) USING DELTA
COMMENT 'mdif: physical endpoints; replaces MOHESR md_source';

CREATE TABLE IF NOT EXISTS ${meta}.source_system_override (
  project_code          STRING NOT NULL,
  connection_id         STRING NOT NULL,
  schema_name           STRING NOT NULL,
  source_system_code    STRING NOT NULL,
  config_version        INT,
  created_at            TIMESTAMP,
  created_by            STRING,
  updated_at            TIMESTAMP,
  updated_by            STRING
) USING DELTA
COMMENT 'mdif: source system by connection and schema; MOHESR md_source_system_override';

CREATE TABLE IF NOT EXISTS ${meta}.load_group (
  project_code          STRING NOT NULL,
  load_group_code       STRING NOT NULL,
  description           STRING,
  cron                  STRING,
  timezone              STRING,
  max_concurrency       INT,
  stop_on_error         BOOLEAN,
  is_active             BOOLEAN,
  config_version        INT,
  created_at            TIMESTAMP,
  created_by            STRING,
  updated_at            TIMESTAMP,
  updated_by            STRING
) USING DELTA
COMMENT 'mdif: schedulable sets of datasets; one batch job per load group';

CREATE TABLE IF NOT EXISTS ${meta}.dataset (
  project_code               STRING NOT NULL,
  dataset_id                 STRING NOT NULL,
  source_system_code         STRING NOT NULL,
  connection_id              STRING NOT NULL,
  load_group_code            STRING,
  tags                       ARRAY<STRING>,
  description                STRING,
  source_schema              STRING,
  source_object              STRING NOT NULL,
  source_query               STRING,
  connector_options          STRING COMMENT 'JSON: pagination, record path, kafka options, file format',
  load_type                  STRING NOT NULL,
  write_mode                 STRING,
  primary_keys               ARRAY<STRING>,
  watermark_column           STRING,
  watermark_column_secondary STRING,
  watermark_type             STRING,
  initial_watermark          STRING,
  lookback_minutes           INT,
  force_full_load            BOOLEAN,
  detect_deletes             BOOLEAN,
  partition_key              STRING,
  partition_column           STRING,
  num_partitions             INT,
  lower_bound                STRING,
  upper_bound                STRING,
  fetch_size                 INT,
  landing_format             STRING,
  landing_retention_days     INT,
  target_table               STRING,
  cluster_by                 ARRAY<STRING>,
  schema_drift_action        STRING,
  expected_column_count      INT,
  load_sequence              INT,
  priority                   INT,
  max_retries                INT,
  retry_interval_sec         INT,
  timeout_sec                INT,
  sla_minutes                INT,
  alert_on_failure           BOOLEAN,
  dq_enabled                 BOOLEAN,
  dq_mode                    STRING,
  dq_failure_policy          STRING,
  dq_error_threshold_pct     DOUBLE,
  is_active                  BOOLEAN,
  config_version             INT,
  created_at                 TIMESTAMP,
  created_by                 STRING,
  updated_at                 TIMESTAMP,
  updated_by                 STRING
) USING DELTA
COMMENT 'mdif: one row per ingested object; replaces MOHESR md_table_ingestion';

CREATE TABLE IF NOT EXISTS ${meta}.dataset_column (
  project_code          STRING NOT NULL,
  dataset_id            STRING NOT NULL,
  source_column         STRING NOT NULL,
  target_column         STRING,
  cast_type             STRING,
  is_primary_key        BOOLEAN,
  is_pii                BOOLEAN,
  mask_rule             STRING,
  ordinal               INT,
  config_version        INT,
  created_at            TIMESTAMP,
  created_by            STRING,
  updated_at            TIMESTAMP,
  updated_by            STRING
) USING DELTA
COMMENT 'mdif: optional per-column rename, cast and PII flags';

CREATE TABLE IF NOT EXISTS ${meta}.config_audit (
  audit_id              STRING NOT NULL,
  project_code          STRING,
  table_name            STRING,
  record_key            STRING,
  action                STRING COMMENT 'insert | update | delete',
  before_json           STRING,
  after_json            STRING,
  changed_by            STRING,
  changed_at            TIMESTAMP,
  source                STRING COMMENT 'ui | yaml | api | bootstrap'
) USING DELTA
CLUSTER BY (project_code, table_name)
COMMENT 'mdif: every metadata change, append-only';
