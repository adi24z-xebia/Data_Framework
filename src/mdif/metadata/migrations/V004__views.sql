-- V004 views (schema <prefix>_logs, plus the DQ scorecard in <prefix>_dq): the operational picture.

CREATE OR REPLACE VIEW ${logs}.vw_batch_run_latest AS
SELECT *
FROM ${logs}.batch_run
QUALIFY ROW_NUMBER() OVER (PARTITION BY batch_id ORDER BY event_seq DESC, event_ts DESC) = 1;

CREATE OR REPLACE VIEW ${logs}.vw_execution_latest AS
SELECT *
FROM ${logs}.execution_log
QUALIFY ROW_NUMBER() OVER (PARTITION BY execution_id ORDER BY event_seq DESC, event_ts DESC) = 1;

-- Latest attempt per dataset, whatever the batch (MOHESR LatestAttempt CTE).
CREATE OR REPLACE VIEW ${logs}.vw_dataset_latest_attempt AS
SELECT *
FROM ${logs}.vw_execution_latest
QUALIFY ROW_NUMBER() OVER (PARTITION BY project_code, dataset_id ORDER BY started_at DESC, attempt DESC) = 1;

-- Current watermark per dataset and resolved database (MOHESR usp_get_current_watermark).
CREATE OR REPLACE VIEW ${logs}.vw_watermark_current AS
SELECT *
FROM ${logs}.watermark_history
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY project_code, dataset_id, coalesce(resolved_database, '')
  ORDER BY recorded_at DESC
) = 1;

-- Datasets whose latest attempt in a batch failed with a retryable category and still have
-- retries left (MOHESR usp_get_failed_tables_for_retry). Keep the category list in sync with
-- mdif.config.enums.RETRYABLE_CATEGORIES (a unit test checks it).
CREATE OR REPLACE VIEW ${logs}.vw_failed_for_retry AS
WITH attempts AS (
  SELECT project_code, batch_id, dataset_id,
         count(*) AS failed_attempts,
         max_by(error_category, started_at) AS last_error_category
  FROM ${logs}.vw_execution_latest
  WHERE status = 'Failed'
  GROUP BY project_code, batch_id, dataset_id
),
latest_in_batch AS (
  SELECT *
  FROM ${logs}.vw_execution_latest
  QUALIFY ROW_NUMBER() OVER (PARTITION BY project_code, batch_id, dataset_id ORDER BY started_at DESC) = 1
)
SELECT a.project_code, a.batch_id, a.dataset_id, a.failed_attempts, a.last_error_category,
       d.max_retries, d.priority, d.load_sequence
FROM attempts a
JOIN latest_in_batch l
  ON l.project_code = a.project_code AND l.batch_id = a.batch_id AND l.dataset_id = a.dataset_id
JOIN ${meta}.dataset d
  ON d.project_code = a.project_code AND d.dataset_id = a.dataset_id
WHERE l.status = 'Failed'
  AND a.failed_attempts < d.max_retries + 1
  AND a.last_error_category IN ('NETWORK', 'TIMEOUT', 'TRANSIENT', 'UNKNOWN');

-- Failed datasets to alert on (MOHESR usp_get_tables_to_alert).
CREATE OR REPLACE VIEW ${logs}.vw_alerts AS
SELECT l.project_code, l.batch_id, l.dataset_id, d.target_table, l.status,
       l.error_category, l.error_message, l.attempt, l.ended_at
FROM ${logs}.vw_dataset_latest_attempt l
JOIN ${meta}.dataset d
  ON d.project_code = l.project_code AND d.dataset_id = l.dataset_id
WHERE l.status IN ('Failed', 'Failed_DQ') AND d.alert_on_failure;

-- Datasets with an SLA whose last success is older than the SLA, or that never succeeded.
CREATE OR REPLACE VIEW ${logs}.vw_sla_breaches AS
WITH last_ok AS (
  SELECT project_code, dataset_id, max(ended_at) AS last_success_at
  FROM ${logs}.vw_execution_latest
  WHERE status = 'Succeeded'
  GROUP BY project_code, dataset_id
)
SELECT d.project_code, d.dataset_id, d.target_table, d.sla_minutes, o.last_success_at,
       timestampdiff(MINUTE, o.last_success_at, current_timestamp()) AS minutes_since_success
FROM ${meta}.dataset d
LEFT JOIN last_ok o
  ON o.project_code = d.project_code AND o.dataset_id = d.dataset_id
WHERE d.is_active AND d.sla_minutes IS NOT NULL
  AND (o.last_success_at IS NULL
       OR timestampdiff(MINUTE, o.last_success_at, current_timestamp()) > d.sla_minutes);

-- DQ scorecard by day, dataset and dimension.
CREATE OR REPLACE VIEW ${dq}.vw_dq_scorecard AS
SELECT project_code, run_date, dataset_id, dq_dimension,
       count(DISTINCT check_name)                         AS checks,
       sum(input_rows)                                    AS rows_checked,
       sum(error_rows)                                    AS error_rows,
       sum(warning_rows)                                  AS warning_rows,
       round(1 - sum(error_rows) / nullif(sum(input_rows), 0), 4) AS pass_rate
FROM ${dq}.check_result
GROUP BY project_code, run_date, dataset_id, dq_dimension;
