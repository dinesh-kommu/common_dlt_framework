-- 03_create_audit_table.sql
-- One row per table loaded per pipeline run. Written by nb_create_run_dlt_pipeline.

CREATE TABLE IF NOT EXISTS syk_dev.control.pipeline_run_audit (
    id                INT        COMMENT 'id from the control table',
    pipeline_name     STRING     COMMENT 'DLT pipeline name',
    pipeline_id       STRING     COMMENT 'DLT pipeline id',
    update_id         STRING     COMMENT 'One pipeline run',
    action            STRING     COMMENT 'CREATED / UPDATED',
    full_refresh      BOOLEAN    COMMENT 'Run was a full refresh',
    run_status        STRING     COMMENT 'COMPLETED / FAILED / CANCELED / TIMED_OUT / ALREADY_RUNNING / INVALID',
    run_start_ts      TIMESTAMP  COMMENT 'Run start',
    run_end_ts        TIMESTAMP  COMMENT 'Run end',
    duration_seconds  BIGINT     COMMENT 'Run time in seconds',
    flow_name         STRING     COMMENT 'Table loaded in the run (bronze, quarantine, silver)',
    flow_status       STRING     COMMENT 'Last status of that table load',
    rows_written      BIGINT     COMMENT 'Rows written to that table',
    rows_upserted     BIGINT     COMMENT 'Rows inserted or updated (silver)',
    rows_deleted      BIGINT     COMMENT 'Rows deleted',
    rows_dropped      BIGINT     COMMENT 'Rows removed by drop rules (see quarantine table)',
    error_message     STRING     COMMENT 'First error of the run',
    start_attempts    INT        COMMENT 'Tries to start the run (more than 1 = another run was in progress)',
    error_count       INT        COMMENT 'Number of errors in the run, also when it completed in the end',
    error_details     STRING     COMMENT 'JSON list of every error: time (IST) and message',
    audit_ts          TIMESTAMP  COMMENT 'When this audit row was written'
)
COMMENT 'One row per table loaded per DLT pipeline run'
CLUSTER BY AUTO;
