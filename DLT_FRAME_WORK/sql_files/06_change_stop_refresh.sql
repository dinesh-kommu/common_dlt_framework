-- 06_change_stop_refresh.sql
-- Change, stop, full refresh and remove one row (change id = 5 to your id).
-- Always write the whole JSON value back: keys you leave out are lost.

-- 1. Look at the current values first
SELECT id, source_object_settings, load_settings, pipeline_settings
FROM syk_dev.control.main_control_table
WHERE id = 5;

-- 2. Change a setting (example: timeout 240 minutes, check every 10 minutes)
UPDATE syk_dev.control.main_control_table
SET pipeline_settings = '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project", "timeout_minutes": 240, "poll_minutes": 10}'
WHERE id = 5;

-- 2b. Give the source its own schema (column names and types). CSV columns are matched by position.
--     Remove "schema" from the JSON (or set it to "") to go back to detected types.
UPDATE syk_dev.control.main_control_table
SET source_object_settings = '{"file_path": "/Volumes/syk_dev/landing/landing_zone/customers/", "schema": "customer_id INT, customer_name STRING, age INT, city STRING, gender STRING", "file_format": "csv", "file_options": {"header": "true"}}'
WHERE id = 5;

-- 3. Stop a source (keep the row)
UPDATE syk_dev.control.main_control_table SET is_active = 0 WHERE id = 5;

-- 4. Start it again
UPDATE syk_dev.control.main_control_table SET is_active = 1 WHERE id = 5;

-- 5. Full refresh once: turn on, run nb_create_run_dlt_pipeline with id = 5, turn off again
UPDATE syk_dev.control.main_control_table
SET pipeline_settings = replace(pipeline_settings, '"full_refresh": false', '"full_refresh": true')
WHERE id = 5;
-- (if full_refresh is not in the JSON yet, write the whole value with "full_refresh": true)

UPDATE syk_dev.control.main_control_table
SET pipeline_settings = replace(pipeline_settings, '"full_refresh": true', '"full_refresh": false')
WHERE id = 5;

-- 6. Remove a row (the pipeline and its tables stay; delete the pipeline on the Pipelines page)
DELETE FROM syk_dev.control.main_control_table WHERE id = 5;
