-- 02_create_control_table.sql
-- One row = one source folder = one silver table = one DLT pipeline.
-- CREATE TABLE IF NOT EXISTS: an existing table and its rows are kept.

CREATE TABLE IF NOT EXISTS syk_dev.control.main_control_table (
    id                           INT     COMMENT 'Unique number for the row',
    source_system                STRING  COMMENT 'Source name, used in pipeline name dlt_<source_system>_<file_name>_<silver table>',
    source_object_settings       STRING  COMMENT 'JSON: file_path, file_name, schema (empty = detect types), file_format, file_options',
    sink_object_settings         STRING  COMMENT 'JSON: unity_catalog_name, schema_name, table_name',
    transformation_settings      STRING  COMMENT 'JSON list: drop / rename / expr',
    data_quality_rules_settings  STRING  COMMENT 'JSON list: expect / drop / fail rules',
    load_settings                STRING  COMMENT 'JSON: load_type, key_columns, scd_type, sequence_by ...',
    pipeline_settings            STRING  COMMENT 'JSON: code_path, root_path, serverless, photon, retry_attempts, timeout_minutes, poll_minutes ...',
    is_active                    INT     COMMENT '1 = run, 0 = skip'
)
COMMENT 'Framework control table: one row = one source = one silver table = one DLT pipeline'
CLUSTER BY AUTO;

-- Old table with fewer columns? Add the missing ones:
-- ALTER TABLE syk_dev.control.main_control_table ADD COLUMNS (source_system STRING, pipeline_settings STRING);
