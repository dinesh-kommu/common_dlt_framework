-- 04_insert_sample_rows.sql
-- Rows 2, 3, 4 (customers, claims, policies). Change code_path / root_path to where you put dlt_files.
-- Row 2 gives its own schema (columns are read with these types); rows 3 and 4 have none, so types are detected.
-- New rows: use the form in orchestration/nb_build_control_entry, it prints the INSERT for you.
-- A single quote inside a JSON value is written twice: ''OPEN''

INSERT INTO syk_dev.control.main_control_table
(id, source_system, source_object_settings, sink_object_settings, transformation_settings,
 data_quality_rules_settings, load_settings, pipeline_settings, is_active)
VALUES
(2, 'insurance',
 '{"file_path": "/Volumes/syk_dev/landing/landing_zone/customers/", "schema": "customer_id INT, customer_name STRING, age INT, city STRING, gender STRING", "file_format": "csv", "file_options": {"header": "true"}}',
 '{"unity_catalog_name": "syk_dev", "schema_name": "silver", "table_name": "slv_insurance_customers"}',
 '[]',
 '[]',
 '{"load_type": "incremental", "key_columns": ["customer_id"], "scd_type": 2}',
 '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project"}',
 1),

(3, 'insurance',
 '{"file_path": "/Volumes/syk_dev/landing/landing_zone/claims/", "file_format": "csv", "file_options": {"header": "true"}}',
 '{"unity_catalog_name": "syk_dev", "schema_name": "silver", "table_name": "slv_insurance_claims"}',
 '[]',
 '[{"name": "valid_status", "constraint": "status IN (''OPEN'',''CLOSED'')", "action": "expect"}]',
 '{"load_type": "incremental", "key_columns": ["policy_id", "claim_id"], "scd_type": 2, "partition_cols": ["claim_date"]}',
 '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project"}',
 1),

(4, 'insurance',
 '{"file_path": "/Volumes/syk_dev/landing/landing_zone/policies/", "file_format": "csv", "file_options": {"header": "true"}}',
 '{"unity_catalog_name": "syk_dev", "schema_name": "silver", "table_name": "slv_insurance_policies"}',
 '[]',
 '[]',
 '{"load_type": "incremental", "key_columns": ["policy_id", "customer_id"], "scd_type": 2}',
 '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project"}',
 1);

-- Check
SELECT id, source_system, sink_object_settings:table_name AS silver_table,
       pipeline_settings:code_path AS code_path, is_active
FROM syk_dev.control.main_control_table
ORDER BY id;
