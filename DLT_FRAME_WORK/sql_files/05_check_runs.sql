-- 05_check_runs.sql
-- Queries on the audit and quarantine tables.

-- Last 50 runs
SELECT id, pipeline_name, run_status, run_start_ts, duration_seconds, start_attempts,
       flow_name, rows_written, rows_upserted, rows_dropped, error_count, error_message
FROM syk_dev.control.pipeline_run_audit
ORDER BY run_start_ts DESC, flow_name
LIMIT 50;

-- Latest status of every id
SELECT id, pipeline_name, run_status, run_start_ts, error_count, error_message
FROM (
    SELECT *, row_number() OVER (PARTITION BY id ORDER BY run_start_ts DESC) AS rn
    FROM syk_dev.control.pipeline_run_audit
)
WHERE rn = 1
ORDER BY id;

-- Runs that did not complete
SELECT DISTINCT id, pipeline_name, run_status, run_start_ts, error_message
FROM syk_dev.control.pipeline_run_audit
WHERE run_status <> 'COMPLETED'
ORDER BY run_start_ts DESC;

-- Rows that failed the metadata checks
SELECT id, audit_ts, error_message
FROM syk_dev.control.pipeline_run_audit
WHERE run_status = 'INVALID'
ORDER BY audit_ts DESC;

-- Runs that completed but had errors on the way, one error per row
SELECT a.id, a.pipeline_name, a.run_start_ts, e.time, e.message
FROM (SELECT DISTINCT id, pipeline_name, run_start_ts, error_details
      FROM syk_dev.control.pipeline_run_audit
      WHERE run_status = 'COMPLETED' AND error_count > 0) a
LATERAL VIEW explode(from_json(a.error_details, 'array<struct<time:string,message:string>>')) t AS e
ORDER BY a.run_start_ts DESC, e.time;

-- Runs that had to wait because another run was in progress
SELECT DISTINCT id, pipeline_name, run_start_ts, start_attempts, run_status
FROM syk_dev.control.pipeline_run_audit
WHERE start_attempts > 1
ORDER BY run_start_ts DESC;

-- Rows removed by drop rules for one source (change the table name)
SELECT failed_rules, quarantined_at, *
FROM syk_dev.quarantine.bronze_slv_insurance_claims_quarantine
ORDER BY quarantined_at DESC;
