# Checks, logs and audit

## Metadata checks

Before a pipeline is created or run, `nb_create_run_dlt_pipeline` checks the row.

**Errors** stop that row. The pipeline is not created or run. The row is saved in the audit table with `run_status = 'INVALID'` and the problems in `error_message`. The other rows still run. At the end the notebook fails, so the job shows the problem.

| Column | Checked |
|---|---|
| `id`, `source_system` | Not empty. `source_system` has only letters, numbers and `_` |
| `source_object_settings` | Valid JSON. `file_path` is given and the folder exists. `file_format` is csv, json, parquet, avro, xml, text or orc. `file_options` is a JSON object |
| `sink_object_settings` | Valid JSON. `unity_catalog_name`, `schema_name`, `table_name` are given |
| `transformation_settings` | Valid JSON list. Each step has a known `type` and its keys (`rename` needs `new_name`, `expr` needs `expression`) |
| `data_quality_rules_settings` | Valid JSON list. Each rule has `name`, `constraint`, `action`. Action is expect, drop or fail. Rule names are unique |
| `load_settings` | Valid JSON. `load_type` is incremental or full. `key_columns` is a non-empty list. `scd_type` is 1 or 2. `intra_dedup` is y or n. `partition_cols` and `zorders` are lists |
| `pipeline_settings` | Valid JSON. `serverless`, `photon`, `full_refresh` are true / false. `cluster` is given when `serverless` is false. `retry_attempts` is 0 or more. `timeout_minutes` is more than 0. `spark_configuration` is a JSON object. `code_path` and `root_path` are given and exist |
| Other active rows | No other row writes to the same silver table or gets the same pipeline name |

**Warnings** are only written to the notebook log. The row still runs.

- `load_settings` has `z_orders` (the framework reads `zorders`)
- `pipeline_settings` has a key the script does not know
- `full_refresh` is `true` (remember to set it back)

The checks do not test whether your SQL in `constraint`, `expression` or `filter_condition` is correct, or whether the columns exist in the files. Those problems show up when the pipeline runs.

See rows that failed the checks:

```sql
SELECT id, audit_ts, error_message
FROM syk_dev.control.pipeline_run_audit
WHERE run_status = 'INVALID'
ORDER BY audit_ts DESC;
```

## Check the runs

```sql
SELECT id, pipeline_name, run_status, run_start_ts, duration_seconds, start_attempts,
       flow_name, rows_written, rows_upserted, rows_dropped, error_count, error_message
FROM syk_dev.control.pipeline_run_audit
ORDER BY run_start_ts DESC, flow_name
LIMIT 50;
```

| Column | Meaning |
|---|---|
| `run_status` | `COMPLETED`, `FAILED`, `CANCELED`, `TIMED_OUT`, `ALREADY_RUNNING` (another run never finished in time), `INVALID` (failed the checks) |
| `start_attempts` | Tries to start the run. More than 1 = another run was in progress and the notebook waited |
| `flow_name` | Table loaded in that run (bronze, quarantine, silver) |
| `rows_written` | Rows written to that table |
| `rows_upserted` | Rows inserted or updated in silver |
| `rows_dropped` | Rows removed by `drop` rules (they are in the quarantine table) |
| `error_message` | First error of the run |
| `error_count` | Number of errors in the run. A `COMPLETED` run can have errors: the pipeline recovered with its retries |
| `error_details` | JSON list of every error, `[{"time": "...", "message": "..."}]`, in time order (IST) |

Runs that completed but had errors on the way, with each error on its own row:

```sql
SELECT a.id, a.pipeline_name, a.run_start_ts, e.time, e.message
FROM (SELECT DISTINCT id, pipeline_name, run_start_ts, error_details
      FROM syk_dev.control.pipeline_run_audit
      WHERE run_status = 'COMPLETED' AND error_count > 0) a
LATERAL VIEW explode(from_json(a.error_details, 'array<struct<time:string,message:string>>')) t AS e
ORDER BY a.run_start_ts DESC, e.time;
```

See dropped rows and which rule they failed:

```sql
SELECT failed_rules, quarantined_at, *
FROM syk_dev.quarantine.bronze_slv_insurance_agents_quarantine
ORDER BY quarantined_at DESC;
```
