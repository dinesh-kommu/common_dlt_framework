# Control table reference

## Columns

| Column | Type | What to put |
|---|---|---|
| `id` | INT | A new number, not used by any other row |
| `source_system` | STRING | Short name of the source, e.g. `insurance`, `sap`. Used in the pipeline name |
| `source_object_settings` | JSON text | Where the files are and how to read them |
| `sink_object_settings` | JSON text | Silver catalog, schema and table name |
| `transformation_settings` | JSON text | List of column changes. `'[]'` = none |
| `data_quality_rules_settings` | JSON text | List of data quality rules. `'[]'` = none |
| `load_settings` | JSON text | Load type, key columns, SCD type ... |
| `pipeline_settings` | JSON text | Compute, retries, timeout, code path ... |
| `is_active` | INT | `1` = run, `0` = skip |

All JSON values are written inside single quotes `'...'` and use double quotes `"..."` inside.

## Each JSON column

### source_object_settings

```json
{
  "file_path": "/Volumes/syk_dev/landing/landing_zone/claims/",
  "file_name": "claims.csv",
  "schema": "policy_id INT, claim_id INT, claim_date DATE, claim_amount DECIMAL(18,2), status STRING",
  "file_format": "csv",
  "file_options": {"header": "true"}
}
```

| Key | Required | Values |
|---|---|---|
| `file_path` | yes | Folder of the landing files. End it with `/` |
| `file_name` | no | Name of the source file, e.g. `claims` or `claims.csv`. Used only in the pipeline name ([06_run_pipelines](06_run_pipelines.md)). It does not change which files are read: all files in `file_path` are read |
| `schema` | no | Column names and types of the files, written like a CREATE TABLE column list: `customer_id INT, customer_name STRING, joined DATE`. Given: the files are read with exactly these columns and types. Empty or missing: column types are detected from the files |
| `file_format` | yes | `csv`, `json`, `parquet`, `avro`, `xml` |
| `file_options` | no | Any Spark / Auto Loader read option. Overrides the defaults. Options for each format are in [05_file_format_settings](05_file_format_settings.md) |

For CSV, only files ending with `.csv` (lower case) are read.

**When you give a `schema`:**

- Write each column as `name TYPE`, separated by commas. Types: `INT`, `BIGINT`, `DOUBLE`, `DECIMAL(18,2)`, `STRING`, `DATE`, `TIMESTAMP`, `BOOLEAN`. A name with a space goes in backticks: `` `customer id` INT ``.
- CSV columns are matched by **position**, not by name. List the columns in the same order as the file. Keep `"header": "true"` so the header line is skipped.
- JSON, XML, Parquet and Avro columns are matched by name.
- A value that does not fit its type (text in an `INT` column) becomes NULL and the original goes to `_rescued_data`.
- New columns that appear in the files later are not added to the table; their values go to `_rescued_data`. Auto Loader does not allow `addNewColumns` together with a given schema, so the framework does not set it. To add a column, add it to `schema` and run a full refresh.
- `inferSchema` and `cloudFiles.inferColumnTypes` are not used.
- The form (`nb_build_control_entry`) and the run notebook both check that the schema can be read, and the form warns when it differs from the columns in the files.

### sink_object_settings

```json
{"unity_catalog_name": "syk_dev", "schema_name": "silver", "table_name": "slv_insurance_claims"}
```

All three keys are required. The table name must be unique across rows.

### transformation_settings

List of steps, applied in order. `'[]'` if none.

```json
[
  {"type": "drop",   "column": "temp_col"},
  {"type": "rename", "column": "cust_nm", "new_name": "customer_name"},
  {"type": "expr",   "column": "city",    "expression": "upper(city)"}
]
```

| type | Keys | What it does |
|---|---|---|
| `drop` | `column` | Removes the column |
| `rename` | `column`, `new_name` | Renames the column |
| `expr` | `column`, `expression` | Sets the column to a SQL expression (new or existing column) |

For `drop` and `rename`, the column must exist in the file, otherwise the run fails.

### data_quality_rules_settings

List of rules. `'[]'` if none.

```json
[
  {"name": "claim_id_not_null", "constraint": "claim_id IS NOT NULL", "action": "fail"},
  {"name": "amount_positive",   "constraint": "claim_amount > 0",      "action": "drop"},
  {"name": "valid_status",      "constraint": "status IN ('OPEN','CLOSED')", "action": "expect"}
]
```

| action | What happens to a row that fails |
|---|---|
| `expect` | Row is kept. The failure is only counted |
| `drop` | Row is removed from bronze and saved in the quarantine table |
| `fail` | The pipeline run stops with an error |

`constraint` is a SQL condition that is true for good rows. `name` must be unique in the list.

The list can be on one line or many lines; both are read the same. The `[ ]` is always needed, even for one rule.

**Single quotes inside a rule.** In an `INSERT` or `UPDATE`, the whole value is inside SQL single quotes `'...'`. So a single quote inside the rule must be written twice:

```sql
UPDATE syk_dev.control.main_control_table
SET data_quality_rules_settings = '[
  {"name": "claim_id_not_null", "constraint": "claim_id IS NOT NULL", "action": "fail"},
  {"name": "amount_positive",   "constraint": "claim_amount > 0",      "action": "drop"},
  {"name": "valid_status",      "constraint": "status IN (''OPEN'',''CLOSED'')", "action": "expect"}
]'
WHERE id = 3;
```

`''OPEN''` is saved in the table as `'OPEN'`. The same applies to `expression` in transformations and to `filter_condition`.

### load_settings

```json
{
  "load_type": "incremental",
  "key_columns": ["policy_id", "claim_id"],
  "scd_type": 2,
  "sequence_by": "record_ingestion_ts",
  "filter_condition": "",
  "intra_dedup": "n",
  "partition_cols": ["claim_date"],
  "zorders": []
}
```

| Key | Required | Values |
|---|---|---|
| `load_type` | yes | `incremental` = only new files (Auto Loader). `full` = latest file only, compared with silver as a full snapshot |
| `key_columns` | yes | List of columns that identify one record |
| `scd_type` | yes | `1` = keep only the latest values. `2` = keep history (new version only when data changes) |
| `sequence_by` | no | Column that decides which record is newer. Default `record_ingestion_ts` |
| `filter_condition` | no | SQL condition to keep only some rows. `""` = no filter |
| `intra_dedup` | no | `y` = remove exact duplicate rows before silver. Default `n` |
| `partition_cols` | no | Partition columns for silver. Used only when `zorders` is empty |
| `zorders` | no | Cluster columns for silver. If both are empty, clustering is automatic |

Write the key as `zorders` (not `z_orders`). The framework reads `zorders`.

### pipeline_settings

```json
{
  "code_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py",
  "root_path": "/Workspace/Users/dineshkommu1@gmail.com/final_project",
  "serverless": true,
  "photon": true,
  "cluster": null,
  "retry_attempts": 5,
  "timeout_minutes": 120,
  "full_refresh": false,
  "spark_configuration": {"spark.sql.shuffle.partitions": "200"}
}
```

| Key | Default | What it does |
|---|---|---|
| `code_path` | none, required | Full path of the pipeline code file, e.g. `.../final_functions/pipeline_entry.py` |
| `root_path` | none, required | Folder added to the Python path, so `import common_functions` works. Usually the project folder |
| `serverless` | `true` | `true` = serverless compute. `false` = use `cluster` |
| `photon` | `true` | Photon on/off (serverless always uses Photon) |
| `cluster` | `null` | Cluster spec, only when `serverless` is `false` (see example below) |
| `retry_attempts` | `5` | How many times the pipeline retries after a failure. Also: how many more times the notebook tries to start the run when another run is still in progress |
| `timeout_minutes` | `120` | Run is stopped and marked `TIMED_OUT` after this time |
| `poll_minutes` | `15` | How often the run status is checked, and the wait between start tries when another run is in progress |
| `full_refresh` | `false` | `true` = full refresh on every run of this pipeline. Set back to `false` after |
| `spark_configuration` | `{}` | Extra Spark settings, or your own values your code reads with `spark.conf.get("key")` |

`code_path` and `root_path` must be in every row. Any other key you leave out uses the default.

**Default Spark settings.** These are added to every pipeline:

| Setting | Value | What it does |
|---|---|---|
| `spark.sql.legacy.timeParserPolicy` | `LEGACY` | Old date / time parsing, so formats like `dd-MM-yyyy` parse the old way |
| `spark.sql.adaptive.enabled` | `true` | Adaptive query execution |
| `spark.sql.adaptive.coalescePartitions.enabled` | `true` | Merges small shuffle partitions |
| `spark.sql.adaptive.skewJoin.enabled` | `true` | Splits skewed join partitions |
| `spark.databricks.delta.schema.autoMerge.enabled` | `true` | mergeSchema: new columns are added to Delta tables on write / MERGE |

A value in the row's `spark_configuration` with the same key replaces the default for that pipeline only. The defaults are in `DEFAULT_SPARK_CONFIGURATION` at the top of `nb_create_run_dlt_pipeline`. Change them there to change them for every pipeline.

On serverless, Databricks allows only some Spark settings. If a run fails with an error about a Spark setting that is not available, remove that setting for that pipeline (see [08_change_stop_refresh](08_change_stop_refresh.md)) or switch the pipeline to a classic cluster.

The script always passes these to the pipeline, so `pipeline_entry.py` can read them:
`metadata_id` (= the row `id`), `control_catalog`, `control_schema`, `control_table`.

Classic cluster example:

```json
"serverless": false,
"cluster": {
  "label": "default",
  "node_type_id": "Standard_DS3_v2",
  "autoscale": {"min_workers": 1, "max_workers": 2, "mode": "ENHANCED"}
}
```
