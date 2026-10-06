-- V003 data quality tables (schema <prefix>_dq). Rule library + mapping follow MOHESR nb_dq_setup
-- (dq_rule_definitions / dq_rules_mapping), keyed by a readable rule_code instead of an
-- identity column so seeds are idempotent across workspaces.

CREATE TABLE IF NOT EXISTS ${dq}.rule_definition (
  rule_code             STRING NOT NULL,
  rule_name             STRING,
  rule_type             STRING,
  dq_dimension          STRING COMMENT 'Completeness | Validity | Uniqueness | Integrity | Timeliness | Consistency',
  check_function        STRING NOT NULL COMMENT 'native DQX function or a registered custom check',
  default_criticality   STRING,
  description           STRING,
  is_custom             BOOLEAN,
  pack                  STRING COMMENT 'core | <domain pack>',
  is_active             BOOLEAN,
  approved_by           STRING,
  effective_from        DATE,
  effective_to          DATE,
  config_version        INT,
  created_at            TIMESTAMP,
  created_by            STRING,
  updated_at            TIMESTAMP,
  updated_by            STRING
) USING DELTA
COMMENT 'mdif: DQ rule library';

CREATE TABLE IF NOT EXISTS ${dq}.rule_mapping (
  project_code          STRING NOT NULL,
  mapping_id            STRING NOT NULL,
  dataset_id            STRING NOT NULL,
  rule_code             STRING NOT NULL,
  check_name            STRING NOT NULL,
  criticality           STRING,
  column_name           STRING,
  check_columns         ARRAY<STRING>,
  allowed_values        ARRAY<STRING>,
  lookup_table          STRING,
  lookup_columns        ARRAY<STRING>,
  min_value             DOUBLE,
  max_value             DOUBLE,
  regex_pattern         STRING,
  regex_negate          BOOLEAN,
  sql_expression        STRING,
  check_args            STRING COMMENT 'JSON: full DQX arguments for complex checks',
  row_filter            STRING COMMENT 'optional SQL condition scoping the check',
  is_active             BOOLEAN,
  config_version        INT,
  created_at            TIMESTAMP,
  created_by            STRING,
  updated_at            TIMESTAMP,
  updated_by            STRING
) USING DELTA
COMMENT 'mdif: rules applied to datasets';

-- DQX's own checks table (databricks.labs.dqx TableChecksStorageConfig). The schema is exactly what
-- DQEngine.save_checks writes and load_checks reads. mdif compiles each dataset's active rule_mapping
-- rows into DQX checks and saves them here with run_config_name = dataset_id before every DQ run, then
-- loads them back from this table and applies them. You can also query it, or load it from your own
-- DQX code: DQEngine(ws).load_checks(TableChecksStorageConfig(location="<this table>", run_config_name="<dataset_id>")).
CREATE TABLE IF NOT EXISTS ${dq}.dqx_checks (
  `name`                STRING,
  `criticality`         STRING,
  `check`               STRUCT<`function`: STRING, for_each_column: ARRAY<STRING>, arguments: MAP<STRING, STRING>>,
  `filter`              STRING,
  run_config_name       STRING,
  user_metadata         MAP<STRING, STRING>,
  created_at            TIMESTAMP,
  rule_fingerprint      STRING,
  rule_set_fingerprint  STRING
) USING DELTA
COMMENT 'DQX checks table (TableChecksStorageConfig); run_config_name = mdif dataset_id';

CREATE TABLE IF NOT EXISTS ${dq}.custom_check (
  function_name         STRING NOT NULL,
  module                STRING,
  pack                  STRING,
  description           STRING,
  arguments             STRING COMMENT 'JSON: argument names and types',
  is_active             BOOLEAN,
  registered_at         TIMESTAMP
) USING DELTA
COMMENT 'mdif: custom DQX check functions shipped in the wheel';

CREATE TABLE IF NOT EXISTS ${dq}.dq_run_log (
  event_id              STRING NOT NULL,
  dq_run_id             STRING NOT NULL,
  project_code          STRING,
  dataset_id            STRING,
  execution_id          STRING,
  batch_id              STRING,
  dq_mode               STRING,
  status                STRING COMMENT 'Succeeded | Failed_DQ | ENGINE_ERROR | Skipped',
  checks_applied        INT,
  checks_skipped        INT,
  skipped_detail        STRING,
  input_rows            BIGINT,
  valid_rows            BIGINT,
  error_rows            BIGINT,
  warning_rows          BIGINT,
  error_pct             DOUBLE,
  silver_table          STRING,
  quarantine_table      STRING,
  message               STRING,
  started_at            TIMESTAMP,
  ended_at              TIMESTAMP
) USING DELTA
CLUSTER BY (dataset_id)
COMMENT 'mdif: one row per dataset DQ run';

CREATE TABLE IF NOT EXISTS ${dq}.check_result (
  result_id             STRING NOT NULL,
  dq_run_id             STRING NOT NULL,
  project_code          STRING,
  dataset_id            STRING,
  rule_code             STRING,
  check_name            STRING,
  criticality           STRING,
  dq_dimension          STRING,
  attribute             STRING,
  input_rows            BIGINT,
  error_rows            BIGINT,
  warning_rows          BIGINT,
  pass_rate             DOUBLE,
  run_date              DATE,
  recorded_at           TIMESTAMP
) USING DELTA
CLUSTER BY (run_date, dataset_id)
COMMENT 'mdif: per-check results; replaces MOHESR dq_fact_result + dq_fact_summary';

CREATE TABLE IF NOT EXISTS ${dq}.failure_sample (
  sample_id             STRING NOT NULL,
  dq_run_id             STRING NOT NULL,
  project_code          STRING,
  dataset_id            STRING,
  check_name            STRING,
  criticality           STRING,
  record_key            STRING,
  failed_columns        STRING,
  failed_value          STRING,
  record_json           STRING,
  captured_at           TIMESTAMP
) USING DELTA
CLUSTER BY (dataset_id)
COMMENT 'mdif: capped sample of failing records per check; replaces MOHESR dq_fact_failures';
