# Insert a new entry

## Make the INSERT script with the form (nb_build_control_entry)

Fill one small form and the notebook prints the `INSERT` script for one row. It does not run the script and does not change any table. You copy the script into the SQL editor and run it.

Only the required values and the optional keys you add go into the script. Keys you do not add are not written; the default is used when the pipeline runs.

### Steps

1. Open `nb_build_control_entry`. The first cell is the form.
2. Fill the 5 required values.
3. To add an optional value, remove the `#` in front of that line and change the value.
4. Run all. The notebook shows:
   - the optional keys, their values, defaults, and which ones you added,
   - the columns in your files (copy names from here into `key_columns`), and the columns of your `source_schema` if you gave one,
   - the file options for your format, what each one is for, and the current value,
   - any problems in the form (`ERROR` lines),
   - the `INSERT` script.
5. Copy the script into the SQL editor and run it.
6. Run `nb_create_run_dlt_pipeline` with that id (or `nb_master_run_all`).

### Smallest form

```python
entry = {
    "source_system": "insurance",
    "file_path":     "/Volumes/syk_dev/landing/landing_zone/claims/",
    "file_format":   "csv",
    "table_name":    "slv_insurance_claims",
    "key_columns":   ["policy_id", "claim_id"],
}
```

Script it makes:

```sql
INSERT INTO syk_dev.control.main_control_table
(id, source_system, source_object_settings, sink_object_settings, transformation_settings, data_quality_rules_settings, load_settings, pipeline_settings, is_active)
VALUES (
 5,
 'insurance',
 '{"file_path": "/Volumes/syk_dev/landing/landing_zone/claims/", "file_format": "csv", "file_options": {"header": "true"}}',
 '{"unity_catalog_name": "syk_dev", "schema_name": "silver", "table_name": "slv_insurance_claims"}',
 '[]',
 '[]',
 '{"load_type": "incremental", "key_columns": ["policy_id", "claim_id"], "scd_type": 2}',
 '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project"}',
 1
);
```

### Form with some optional values

```python
entry = {
    "source_system": "insurance",
    "file_path":     "/Volumes/syk_dev/landing/landing_zone/claims/",
    "file_format":   "csv",
    "table_name":    "slv_insurance_claims",
    "key_columns":   ["policy_id", "claim_id"],

    "file_name":          "claims.csv",
    "source_schema":      "policy_id INT, claim_id INT, claim_date DATE, claim_amount DECIMAL(18,2), status STRING",
    "scd_type":           1,
    "file_options":       {"delimiter": "|"},
    "partition_cols":     ["claim_date"],
    "data_quality_rules": [{"name": "valid_status", "constraint": "status IN ('OPEN','CLOSED')", "action": "expect"}],
    "pipeline":           {"timeout_minutes": 240},
}
```

In the form, write single quotes normally (`'OPEN'`). The script has them doubled (`''OPEN''`), which is what SQL needs.

### Form keys

| Key | Required | Default | Written to the script |
|---|---|---|---|
| `source_system` | yes | | always |
| `file_path` | yes | | always |
| `file_format` | yes | | always |
| `table_name` | yes | | always |
| `key_columns` | yes | | always |
| `file_name` | no | not in the pipeline name | only if you add it. Only used in the pipeline name |
| `source_schema` | no | types detected from the files | only if you add it, as `"schema"` in `source_object_settings`. Column names and types, e.g. `customer_id INT, customer_name STRING`. CSV columns are matched by position |
| `id` | no | next free id | always |
| `load_type` | no | `incremental` | always (the pipeline needs it) |
| `scd_type` | no | `2` | always (the pipeline needs it) |
| `file_options` | no | csv: `{"header": "true"}`, xml: `{"rowTag": "row"}`, others: `{}` | always (the pipeline needs it) |
| `data_quality_rules` | no | `[]` | always (own column) |
| `transformations` | no | `[]` | always (own column) |
| `partition_cols` | no | `[]` | only if you add it |
| `zorders` | no | `[]` | only if you add it |
| `sequence_by` | no | `record_ingestion_ts` | only if you add it |
| `intra_dedup` | no | `n` | only if you add it |
| `silver_catalog` | no | `syk_dev` | always (part of the silver table name) |
| `silver_schema` | no | `silver` | always (part of the silver table name) |
| `pipeline` | no | serverless, photon, 5 retries, 120 min timeout, no full refresh | `code_path` and `root_path` always; other keys only if you add them |
| `is_active` | no | `1` | always |

Keys for `pipeline`: `serverless`, `photon`, `retry_attempts`, `timeout_minutes`, `full_refresh`, `spark_configuration`, `cluster`, `code_path`, `root_path`.

### What the form checks

Required values are given, no unknown keys (also inside `pipeline`), format / load type / SCD type / intra_dedup are allowed, lists and `{...}` values have the right shape, data quality rules have name / constraint / action, key / partition / zorder columns exist in the files (when the files can be read), the id is not already used, and no other id uses the same silver table.

If there is a problem, the script is still printed with a note on top. Fix the form and run again before you use it. `nb_create_run_dlt_pipeline` does the full check ([07_checks_and_audit](07_checks_and_audit.md)) before it runs the pipeline.

## Add a new table

Copy this, change the values, and run it.

```sql
INSERT INTO syk_dev.control.main_control_table
(id, source_system, source_object_settings, sink_object_settings, transformation_settings,
 data_quality_rules_settings, load_settings, pipeline_settings, is_active)
VALUES (
 5,                                   -- new id
 'insurance',                         -- source system
 '{"file_path": "/Volumes/syk_dev/landing/landing_zone/agents/", "file_format": "csv", "file_options": {"header": "true", "inferSchema": "true"}}',
 '{"unity_catalog_name": "syk_dev", "schema_name": "silver", "table_name": "slv_insurance_agents"}',
 '[]',
 '[{"name": "agent_id_not_null", "constraint": "agent_id IS NOT NULL", "action": "drop"}]',
 '{"load_type": "incremental", "key_columns": ["agent_id"], "scd_type": 2, "sequence_by": "record_ingestion_ts", "filter_condition": "", "intra_dedup": "n", "partition_cols": [], "zorders": []}',
 '{"code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py", "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project", "serverless": true, "photon": true, "retry_attempts": 5, "timeout_minutes": 120, "full_refresh": false}',
 1
);
```

Then run `nb_create_run_dlt_pipeline` with `id = 5`. The pipeline `dlt_insurance_slv_insurance_agents` is created and run (with `"file_name": "agents.csv"` it would be `dlt_insurance_agents_slv_insurance_agents`).

The script checks the row first ([07_checks_and_audit](07_checks_and_audit.md)). If something is wrong, the notebook log shows each problem and the pipeline is not created.

Make sure the landing folder has at least one file before the first run.
