# Change, stop, full refresh, remove

## Change, stop, remove

How to change a setting:

1. Look at the current value.
2. Copy it, change what you need, and write the whole value back with `UPDATE`.
3. Run `nb_create_run_dlt_pipeline` with that `id`. The pipeline is updated with the new settings and run.

Always write the full JSON value back. Keys you leave out of `pipeline_settings` go back to their default; keys you leave out of the other columns are lost.

Look at the current values:

```sql
SELECT id, source_object_settings, transformation_settings, data_quality_rules_settings,
       load_settings, pipeline_settings
FROM syk_dev.control.main_control_table
WHERE id = 5;
```

### Change the source folder or read options

```sql
UPDATE syk_dev.control.main_control_table
SET source_object_settings = '{"file_path": "/Volumes/syk_dev/landing/landing_zone/agents_v2/", "file_format": "csv", "file_options": {"header": "true", "inferSchema": "true", "delimiter": "|"}}'
WHERE id = 5;
```

### Give the source its own schema, or remove it

Add `"schema"` to `source_object_settings`. CSV columns are matched by position, so list them in the file's order.

```sql
UPDATE syk_dev.control.main_control_table
SET source_object_settings = '{"file_path": "/Volumes/syk_dev/landing/landing_zone/customers/", "schema": "customer_id INT, customer_name STRING, age INT, city STRING, gender STRING", "file_format": "csv", "file_options": {"header": "true"}}'
WHERE id = 2;
```

To go back to detected types, write the value again without `"schema"` (or with `"schema": ""`). Changing the schema of a table that already has data needs one full refresh.

### Add a data quality rule

Old value: one rule. New value: the old rule plus a new one.

```sql
UPDATE syk_dev.control.main_control_table
SET data_quality_rules_settings = '[
  {"name": "agent_id_not_null", "constraint": "agent_id IS NOT NULL", "action": "drop"},
  {"name": "valid_email", "constraint": "email LIKE ''%@%''", "action": "expect"}
]'
WHERE id = 5;
```

A single quote inside the value is written as two single quotes: `''%@%''` is saved as `'%@%'`.

Remove all rules:

```sql
UPDATE syk_dev.control.main_control_table SET data_quality_rules_settings = '[]' WHERE id = 5;
```

### Add transformations

```sql
UPDATE syk_dev.control.main_control_table
SET transformation_settings = '[
  {"type": "rename", "column": "agent_nm", "new_name": "agent_name"},
  {"type": "expr",   "column": "agent_name", "expression": "initcap(trim(agent_name))"},
  {"type": "drop",   "column": "temp_col"}
]'
WHERE id = 5;
```

Steps run in the order written. An `expr` after a `rename` uses the new name.

### Change key columns, SCD type or load type

```sql
UPDATE syk_dev.control.main_control_table
SET load_settings = '{"load_type": "incremental", "key_columns": ["agent_id", "branch_id"], "scd_type": 1, "sequence_by": "record_ingestion_ts", "filter_condition": "", "intra_dedup": "n", "partition_cols": [], "zorders": ["branch_id"]}'
WHERE id = 5;
```

Changing `key_columns`, `scd_type`, `load_type`, `partition_cols` or `zorders` needs one full refresh (see below).

### Change timeout and retries

```sql
UPDATE syk_dev.control.main_control_table
SET pipeline_settings = '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project", "serverless": true, "photon": true, "retry_attempts": 3, "timeout_minutes": 240, "full_refresh": false}'
WHERE id = 5;
```

### Add or change Spark settings for one pipeline

Add your settings inside `spark_configuration`. They are added on top of the default Spark settings.

```sql
UPDATE syk_dev.control.main_control_table
SET pipeline_settings = '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project", "serverless": true, "photon": true, "retry_attempts": 5, "timeout_minutes": 120, "full_refresh": false,
  "spark_configuration": {
    "spark.sql.shuffle.partitions": "400",
    "spark.sql.session.timeZone": "Asia/Kolkata",
    "source_region": "south"
  }}'
WHERE id = 5;
```

- `spark.sql.shuffle.partitions` and `spark.sql.session.timeZone` are Spark settings.
- `source_region` is your own value. Read it in the pipeline code with `spark.conf.get("source_region")`.

Turn off a default for one pipeline (same key, new value):

```sql
UPDATE syk_dev.control.main_control_table
SET pipeline_settings = '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project", "serverless": true, "photon": true, "retry_attempts": 5, "timeout_minutes": 120, "full_refresh": false,
  "spark_configuration": {"spark.sql.legacy.timeParserPolicy": "CORRECTED"}}'
WHERE id = 5;
```

### Move one pipeline to a classic cluster

```sql
UPDATE syk_dev.control.main_control_table
SET pipeline_settings = '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project", "serverless": false, "photon": true, "retry_attempts": 5, "timeout_minutes": 120, "full_refresh": false,
  "cluster": {"label": "default", "node_type_id": "Standard_DS3_v2", "autoscale": {"min_workers": 1, "max_workers": 4, "mode": "ENHANCED"}}}'
WHERE id = 5;
```

### Add a new kind of setting (needs a code change)

| What you want to add | Where to put it | Code change |
|---|---|---|
| A Spark setting | `pipeline_settings.spark_configuration` | None |
| Your own value for the pipeline code | `pipeline_settings.spark_configuration`, read with `spark.conf.get("key")` | Read it in `pipeline_entry.py` |
| A new read option (Auto Loader / Spark) | `source_object_settings.file_options` | None |
| A new key in `load_settings` | `load_settings` | Add `load_settings:<key> AS <key>` to the query in `read_meta_data` (common_functions.py) and use it in `pipeline_entry.py` |
| A new pipeline setting (e.g. `development`, `continuous`) | `pipeline_settings` | Add the key to `DEFAULT_PIPELINE_SETTINGS` and to the body in `build_pipeline` (nb_create_run_dlt_pipeline) |

`read_meta_data` reads only the keys listed in its query. A key in `load_settings` that is not in the query is ignored. For example, `filter_condition` is not read today.

Stop a table (keep the row):

```sql
UPDATE syk_dev.control.main_control_table SET is_active = 0 WHERE id = 5;
```

Full refresh once (only from the control table):

```sql
-- 1. turn it on
UPDATE syk_dev.control.main_control_table
SET pipeline_settings = replace(pipeline_settings, '"full_refresh": false', '"full_refresh": true')
WHERE id = 5;

-- 2. run nb_create_run_dlt_pipeline with id = 5

-- 3. turn it off again, otherwise every run is a full refresh
UPDATE syk_dev.control.main_control_table
SET pipeline_settings = replace(pipeline_settings, '"full_refresh": true', '"full_refresh": false')
WHERE id = 5;
```

The `replace` only works when the text is written exactly as `"full_refresh": false` (one space after the colon). If not, update the whole `pipeline_settings` value.

Remove a row:

```sql
DELETE FROM syk_dev.control.main_control_table WHERE id = 5;
```

The pipeline and tables are not deleted. Delete the pipeline in the Pipelines page if you do not need it.
