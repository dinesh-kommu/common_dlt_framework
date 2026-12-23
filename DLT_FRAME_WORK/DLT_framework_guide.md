# DLT framework guide

One control table drives everything: you insert one row per source, run one notebook, and the framework creates, runs and records a DLT pipeline for that row.

## Contents

1. [Overview and folders](#overview-and-folders)
2. [Setup (once)](#setup-once)
3. [Insert a new entry](#insert-a-new-entry)
4. [Control table reference](#control-table-reference)
5. [File format settings (file_options)](#file-format-settings-file_options)
6. [Run the pipelines](#run-the-pipelines)
7. [Checks, logs and audit](#checks-logs-and-audit)
8. [Change, stop, full refresh, remove](#change-stop-full-refresh-remove)
9. [Troubleshooting](#troubleshooting)

---

# Overview and folders

How to add, change and stop a table load using `syk_dev.control.main_control_table`.

One row in the control table = one source folder = one silver table = one DLT pipeline.

Folders in `dlt_framework.zip`:

```
dlt_framework/
├── README.md                        start here: what to read, in order
├── docs/                            the guide, one document per topic
│   ├── 01_overview_and_folders.md
│   ├── 02_setup.md
│   ├── 03_insert_new_entry.md
│   ├── 04_control_table_reference.md
│   ├── 05_file_format_settings.md
│   ├── 06_run_pipelines.md
│   ├── 07_checks_and_audit.md
│   ├── 08_change_stop_refresh.md
│   └── 09_troubleshooting.md
├── dlt_files/                       code that runs INSIDE every DLT pipeline
│   ├── pipeline_entry.py            pipeline source file: reads metadata_id, calls the framework
│   └── common_functions.py          framework: bronze, quarantine, silver, logs
├── orchestration/                   notebooks that create, run and check the pipelines
│   ├── nb_setup_control_tables.py   run once: schemas, control table, audit table
│   ├── nb_build_control_entry.py    form -> INSERT script for a new row
│   ├── nb_master_run_all.py         schedule this one: runs every active row
│   └── nb_create_run_dlt_pipeline.py  one row: check, create / update, run, wait, audit
└── sql_files/                       SQL to run in the SQL editor
    ├── 01_create_schemas.sql
    ├── 02_create_control_table.sql
    ├── 03_create_audit_table.sql
    ├── 04_insert_sample_rows.sql
    ├── 05_check_runs.sql
    └── 06_change_stop_refresh.sql
```

| File | What it is |
|---|---|
| `dlt_files/pipeline_entry.py` | The source file of every DLT pipeline (`code_path`). Reads `metadata_id`, `control_catalog`, `control_schema`, `control_table` from the pipeline settings, reads each row with `read_meta_data` and defines bronze, quarantine and silver with `bronze_to_silver`. `metadata_id` can hold one id or several (`2,3`) |
| `dlt_files/common_functions.py` | Framework functions, imported by `pipeline_entry.py` from the same folder |
| `orchestration/nb_setup_control_tables` | Run once. Creates schemas, control table and audit table (same as `sql_files/01` to `03`) |
| `orchestration/nb_build_control_entry` | One small form: fill 5 required values, add only the optional keys you need. Prints the INSERT script. See [03_insert_new_entry](#insert-a-new-entry) |
| `orchestration/nb_master_run_all` | Master. Reads all active entries and runs `nb_create_run_dlt_pipeline` for each one. Schedule this one |
| `orchestration/nb_create_run_dlt_pipeline` | Checks, creates / updates, runs and audits the pipeline for one entry (or all, if `id` is empty) |
| `sql_files/01` to `03` | Create schemas, control table, audit table (instead of the setup notebook) |
| `sql_files/04_insert_sample_rows.sql` | Rows 2, 3, 4 (customers, claims, policies) |
| `sql_files/05_check_runs.sql` | Audit and quarantine queries: last runs, latest status per id, failures, errors, waits |
| `sql_files/06_change_stop_refresh.sql` | Change a setting, stop / start a row, full refresh once, remove a row |

**Where to put the folders in the workspace.** Keep each folder together:

- `dlt_files/`: both files in one folder. Point every row's `code_path` at `pipeline_entry.py` in that folder and `root_path` at that folder or its parent. Example: upload to `/Workspace/Users/dineshkommu1@gmail.com/final_project/dlt_files/`, then `code_path` = `.../final_project/dlt_files/pipeline_entry.py`, `root_path` = `.../final_project/dlt_files`. The defaults in the notebooks and sample rows still point to `.../final_project/final_functions/`. Change them (widgets `code_path` / `root_path` in `nb_setup_control_tables`, `PIPELINE_PATHS` in `nb_build_control_entry`, and `04_insert_sample_rows.sql`) if you move the files.
- `orchestration/`: all four notebooks in one folder; the master finds `./nb_create_run_dlt_pipeline` next to it.
- `sql_files/`: anywhere; open them in the SQL editor.

---|---|
| `nb_setup_control_tables` | Run once. Creates schemas, control table and audit table |
| `nb_build_control_entry` | One small form: fill 5 required values, add only the optional keys you need. Prints the INSERT script. See [03_insert_new_entry](#insert-a-new-entry) |
| `nb_master_run_all` | Master. Reads all active entries and runs `nb_create_run_dlt_pipeline` for each one. Schedule this one |
| `nb_create_run_dlt_pipeline` | Checks, creates / updates, runs and audits the pipeline for one entry (or all, if `id` is empty) |
| `common_functions.py` | Framework functions used by `pipeline_entry.py` |

---

## Where the tables are created

The catalog comes from `sink_object_settings.unity_catalog_name`.

| Table | Name | Example |
|---|---|---|
| Bronze | `<catalog>.bronze.bronze_<silver table>` | `syk_dev.bronze.bronze_slv_insurance_claims` |
| Quarantine (rows removed by `drop` rules) | `<catalog>.quarantine.bronze_<silver table>_quarantine` | `syk_dev.quarantine.bronze_slv_insurance_claims_quarantine` |
| Silver | `<catalog>.<schema>.<table>` from `sink_object_settings` | `syk_dev.silver.slv_insurance_claims` |

The quarantine table is created only when the row has at least one `drop` rule.

---

# Setup (once)

## Setup (once)

Run `nb_setup_control_tables`. Widgets:

| Widget | Default | What it is |
|---|---|---|
| `catalog` | `syk_dev` | Catalog for everything |
| `control_schema` | `control` | Schema of the control and audit tables |
| `control_table` | `main_control_table` | Control table name |
| `audit_table` | `pipeline_run_audit` | Audit table name |
| `data_schemas` | `bronze,quarantine,silver` | Schemas to create for the data tables |
| `insert_sample_rows` | `no` | `yes` = insert or update rows 2, 3, 4 (customers, claims, policies) |
| `code_path` | `.../final_project/final_functions/pipeline_entry.py` | Saved in `pipeline_settings` of the sample rows |
| `root_path` | `.../final_project` | Saved in `pipeline_settings` of the sample rows |

It can be run again at any time:

- A schema or table that does not exist is created.
- A table that exists is not dropped. Only missing columns are added. Existing rows stay.

Use the same `catalog`, `control_schema`, `control_table` and `audit_table` values in `nb_create_run_dlt_pipeline`.

---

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

If there is a problem, the script is still printed with a note on top. Fix the form and run again before you use it. `nb_create_run_dlt_pipeline` does the full check ([07_checks_and_audit](#checks-logs-and-audit)) before it runs the pipeline.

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

The script checks the row first ([07_checks_and_audit](#checks-logs-and-audit)). If something is wrong, the notebook log shows each problem and the pipeline is not created.

Make sure the landing folder has at least one file before the first run.

---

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
| `file_name` | no | Name of the source file, e.g. `claims` or `claims.csv`. Used only in the pipeline name ([06_run_pipelines](#run-the-pipelines)). It does not change which files are read: all files in `file_path` are read |
| `schema` | no | Column names and types of the files, written like a CREATE TABLE column list: `customer_id INT, customer_name STRING, joined DATE`. Given: the files are read with exactly these columns and types. Empty or missing: column types are detected from the files |
| `file_format` | yes | `csv`, `json`, `parquet`, `avro`, `xml` |
| `file_options` | no | Any Spark / Auto Loader read option. Overrides the defaults. Options for each format are in [05_file_format_settings](#file-format-settings-file_options) |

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

On serverless, Databricks allows only some Spark settings. If a run fails with an error about a Spark setting that is not available, remove that setting for that pipeline (see [08_change_stop_refresh](#change-stop-full-refresh-remove)) or switch the pipeline to a classic cluster.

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

---

# File format settings (file_options)

## File format settings (file_options)

Put these in `source_object_settings.file_options`. Each format has its own options.
Options you leave out use the Spark / framework default.

All values are written as text in double quotes, also numbers and true / false: `"header": "true"`, `"cloudFiles.maxFilesPerTrigger": "500"`.

`nb_build_control_entry` shows the options of the format you pick, with what each one is for.

### Your own schema or detected types

`source_object_settings.schema` decides how column types are found:

| `schema` | What happens |
|---|---|
| empty or missing | Types are detected from the files: `inferSchema` (full load) or `cloudFiles.inferColumnTypes` (incremental). New columns are added (`addNewColumns`) |
| given, e.g. `customer_id INT, customer_name STRING` | The files are read with exactly these columns and types. Type detection is off, and new columns go to `_rescued_data` instead of being added |

With a schema, do not set `cloudFiles.schemaEvolutionMode` to `addNewColumns`: Auto Loader refuses it. `rescue`, `failOnNewColumns` and `none` work. Rules for writing the schema: [04_control_table_reference](#control-table-reference).

### csv

Use for delimited text files (comma, pipe, tab ...).

Framework already sets: `pathGlobFilter = *.csv`, `rescuedDataColumn = _rescued_data`; full load also `inferSchema = true`; incremental also `cloudFiles.inferColumnTypes = true`.

| Option | Values | What it is for |
|---|---|---|
| `header` | `true` / `false` | First line has the column names. Spark default is false, so set true when the file has a header row |
| `delimiter` | text | Column separator, e.g. \| or ; or \t. Default is , |
| `quote` | text | Character around text values. Default is " |
| `escape` | text | Character before a quote inside a value. Default is \ |
| `multiLine` | `true` / `false` | true when one record can go over many lines (line breaks inside quoted values) |
| `encoding` | text | File encoding, e.g. UTF-8, ISO-8859-1, UTF-16. Default UTF-8 |
| `nullValue` | text | Text that means NULL, e.g. NA, NULL, - |
| `emptyValue` | text | Value to use for empty strings |
| `dateFormat` | text | Date pattern in the file, e.g. dd-MM-yyyy or dd/MM/yyyy |
| `timestampFormat` | text | Timestamp pattern in the file, e.g. dd-MM-yyyy HH:mm:ss |
| `mode` | `PERMISSIVE` / `DROPMALFORMED` / `FAILFAST` | Bad rows: PERMISSIVE keeps them (bad parts go to _rescued_data), DROPMALFORMED skips them, FAILFAST stops the run |
| `ignoreLeadingWhiteSpace` | `true` / `false` | true = remove spaces before each value |
| `ignoreTrailingWhiteSpace` | `true` / `false` | true = remove spaces after each value |
| `skipRows` | text | Number of lines to skip at the top of the file before the header |
| `inferSchema` | `true` / `false` | Full load only: detect column types. Incremental uses cloudFiles.inferColumnTypes instead |

Example:

```json
"file_options": {"header": "true", "delimiter": "|", "dateFormat": "dd-MM-yyyy", "nullValue": "NA"}
```

### json

Use for JSON files: one record per line (JSON Lines), or one big JSON document / array per file (`multiLine = true`).

Framework already sets: `rescuedDataColumn = _rescued_data`; incremental also `cloudFiles.inferColumnTypes = true`.

| Option | Values | What it is for |
|---|---|---|
| `multiLine` | `true` / `false` | true = one record over many lines, or the whole file is one JSON array. false = one record per line |
| `mode` | `PERMISSIVE` / `DROPMALFORMED` / `FAILFAST` | Bad records: keep, skip, or stop the run |
| `primitivesAsString` | `true` / `false` | true = read numbers and booleans as text |
| `allowComments` | `true` / `false` | true = allow // and /* */ comments in the file |
| `allowSingleQuotes` | `true` / `false` | true = allow 'single quotes' around names and values |
| `dateFormat` | text | Date pattern in the file, e.g. dd-MM-yyyy |
| `timestampFormat` | text | Timestamp pattern in the file |
| `encoding` | text | File encoding. Default UTF-8 |

Example:

```json
"file_options": {"multiLine": "true"}
```

### parquet

Use for Parquet files, e.g. exports from another Spark / Databricks / ADF copy.

Framework already sets: `rescuedDataColumn = _rescued_data`. Parquet files carry their own column types, so most loads need no options.

| Option | Values | What it is for |
|---|---|---|
| `mergeSchema` | `true` / `false` | Full load: combine columns when files have different column sets |
| `datetimeRebaseMode` | `EXCEPTION` / `CORRECTED` / `LEGACY` | Very old dates (before 1582) written by old Spark / Hive. LEGACY reads them the old way |
| `int96RebaseMode` | `EXCEPTION` / `CORRECTED` / `LEGACY` | Same as above for INT96 timestamps (files from Hive / Impala) |

Example:

```json
"file_options": {}
```

### avro

Use for Avro files, e.g. Kafka / Event Hub capture files.

Framework already sets: `rescuedDataColumn = _rescued_data`. Avro files carry their own schema.

| Option | Values | What it is for |
|---|---|---|
| `mergeSchema` | `true` / `false` | Full load: combine columns when files have different column sets |
| `avroSchema` | text | Avro schema (JSON) to read the files with, instead of the schema inside the file |
| `datetimeRebaseMode` | `EXCEPTION` / `CORRECTED` / `LEGACY` | Very old dates written by old Spark / Hive |

Example:

```json
"file_options": {}
```

### orc

Use for ORC files from Hive.

ORC files carry their own column types. Most loads need no options.

| Option | Values | What it is for |
|---|---|---|
| `mergeSchema` | `true` / `false` | Full load: combine columns when files have different column sets |

Example:

```json
"file_options": {}
```

### xml

Use for XML files, e.g. SAP IDoc exports.

Framework already sets: `rescuedDataColumn = _rescued_data`; incremental also `cloudFiles.inferColumnTypes = true`. `rowTag` is required.

| Option | Values | What it is for |
|---|---|---|
| `rowTag` | text | Required. XML element that is one row, e.g. claim for <claim>...</claim> |
| `attributePrefix` | text | Prefix for XML attributes turned into columns. Default _ |
| `valueTag` | text | Column name for the element text when the element also has attributes. Default _VALUE |
| `ignoreNamespace` | `true` / `false` | true = ignore namespace prefixes like ns:claim |
| `mode` | `PERMISSIVE` / `DROPMALFORMED` / `FAILFAST` | Bad records: keep, skip, or stop the run |
| `dateFormat` | text | Date pattern in the file |
| `timestampFormat` | text | Timestamp pattern in the file |
| `encoding` | text | File encoding. Default UTF-8 |

Example:

```json
"file_options": {"rowTag": "claim", "attributePrefix": "_"}
```

### text

Use when you want each line as text and will split it later with an `expr` transformation.

Each row has one column, `value`, with the line (or the whole file).

| Option | Values | What it is for |
|---|---|---|
| `wholetext` | `true` / `false` | true = the whole file is one row. false = one row per line |
| `lineSep` | text | Line separator. Default handles \n, \r\n and \r |

Example:

```json
"file_options": {"wholetext": "false"}
```

### Options for every format

| Option | Values | What it is for |
|---|---|---|
| `pathGlobFilter` | text | Read only files whose name matches, e.g. claims_*.csv. Framework default for CSV is *.csv |
| `modifiedAfter` | text | Read only files changed after this time, e.g. 2026-12-01T00:00:00 |

### Auto Loader options (only for `load_type = incremental`)

These control how new files are found and how new columns are handled.

| Option | Values | What it is for |
|---|---|---|
| `cloudFiles.schemaEvolutionMode` | `addNewColumns` / `rescue` / `failOnNewColumns` / `none` | New columns in a file: addNewColumns (framework default) stops once and adds them, rescue puts them in _rescued_data, failOnNewColumns stops, none ignores them |
| `cloudFiles.schemaHints` | text | Fix the type of some columns, e.g. claim_amount DECIMAL(18,2), claim_date DATE |
| `cloudFiles.inferColumnTypes` | `true` / `false` | Detect column types for csv/json/xml. Framework default true. false = all columns are text |
| `cloudFiles.allowOverwrites` | `true` / `false` | true = read a file again when it is overwritten with the same name |
| `cloudFiles.includeExistingFiles` | `true` / `false` | false = at the first run skip files already in the folder, read only new ones |
| `cloudFiles.maxFilesPerTrigger` | text | Most files per batch. Framework default 10000 |

Example: fix two column types and re-read overwritten files:

```json
"file_options": {"header": "true", "cloudFiles.schemaHints": "claim_amount DECIMAL(18,2), claim_date DATE", "cloudFiles.allowOverwrites": "true"}
```

`inferSchema` is for full load only. In incremental load Auto Loader ignores it and uses `cloudFiles.inferColumnTypes`, which the framework already turns on.

---

# Run the pipelines

## What happens when you run the script

### Master notebook (normal use)

Run or schedule `nb_master_run_all`. Keep it in the same folder as `nb_create_run_dlt_pipeline`.

It reads every entry with `is_active = 1` and runs `nb_create_run_dlt_pipeline` once for each `id`. At the end it shows one summary (id, pipeline, status, time, error). If any entry did not complete, the master fails, so the job shows it. The other entries still run.

| Widget | Default | What it does |
|---|---|---|
| `max_parallel` | `1` | How many entries run at the same time. `1` = one after another, in id order |
| `ids` | empty | Empty = all active entries. `2,4` = only these |
| `catalog`, `control_schema`, `control_table`, `audit_table` | `syk_dev`, `control`, `main_control_table`, `pipeline_run_audit` | Where the control and audit tables are |
| `child_notebook` | `./nb_create_run_dlt_pipeline` | Path of the run notebook, if it is in another folder |

Each entry runs as its own notebook run, so its log is separate. Open it from the master's output (the link under each notebook run).

### Run notebook (one entry)

`nb_create_run_dlt_pipeline` does the work for each entry. You can also run it directly to test one entry with `id = 3`.

For every row where `is_active = 1` it:

0. Checks the row (see [07_checks_and_audit](#checks-logs-and-audit)). A row with errors is not run and is saved in the audit table as `INVALID`.
1. Makes the pipeline name: `dlt_<source_system>_<file_name>_<silver table name>`
   - `file_name` comes from `source_object_settings`. The extension is removed and anything that is not a letter or number becomes `_`.
   - Without `file_name` the name is `dlt_<source_system>_<silver table name>`.
   - Example: `insurance`, `claims.csv`, `slv_insurance_claims` -> `dlt_insurance_claims_slv_insurance_claims`
   - Example without file_name: `insurance`, `slv_insurance_claims` -> `dlt_insurance_slv_insurance_claims`
2. Creates the pipeline if it does not exist. If it exists, it updates the settings from the row.
3. Starts the pipeline. If another run of that pipeline is still in progress, it writes that down, waits `poll_minutes` (15) and tries again, up to `retry_attempts` (5) more times. If it is still busy after that, the row ends as `ALREADY_RUNNING`.
4. Checks the run every `poll_minutes` (15) until it ends. The pipeline retries failures itself (`retry_attempts`), so the notebook waits for the final result. At `timeout_minutes` the pipeline is stopped (`TIMED_OUT`).
5. Writes the result to `syk_dev.control.pipeline_run_audit`, with every error of the run, also when the run completed in the end.

Notebook widgets:

| Widget | Value | What it does |
|---|---|---|
| `id` | empty | Runs all active rows, one after another, in id order |
| `id` | `3` | Runs only row 3 |
| `catalog`, `control_schema`, `control_table`, `audit_table` | `syk_dev`, `control`, `main_control_table`, `pipeline_run_audit` | Where the control and audit tables are |

---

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

---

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

---

# Troubleshooting

Most problems show up as an `ERROR` line in the notebook output or as `error_message` / `error_details` in the audit table (see [07_checks_and_audit](#checks-logs-and-audit)).

| What you see | Likely cause | Fix |
|---|---|---|
| `run_status = INVALID` | The row failed the checks | Read `error_message`, fix the row, run again |
| `run_status = ALREADY_RUNNING` | Another run of the same pipeline was still going after all start tries (5 × 15 min) | Check that run on the Pipelines page; raise `retry_attempts` or `poll_minutes` if runs often overlap |
| `COMPLETED` with `error_count` above 0 | The pipeline hit errors and recovered with its retries | Read `error_details`; nothing to fix if they do not repeat |
| INSERT fails near `OPEN` or another word | A single quote inside a JSON value | Write it twice: `''OPEN''`, or use `nb_build_control_entry` |
| New file not loaded (incremental) | A file with the same name was uploaded again; Auto Loader skips names it has seen | Upload with a new name, or add `"cloudFiles.allowOverwrites": "true"` to `file_options` |
| Unchanged records get a new SCD 2 version | Silver was loaded before the history fix | One full refresh of that pipeline |
| `key_columns not found in the files` | Wrong name, or the CSV header is not read | Check names against the columns the form prints; keep `"header": "true"` |
| `No module named common_functions` | `pipeline_entry.py` and `common_functions.py` are not in the same folder | Keep both in `dlt_files/` and point `code_path` there |
| `metadata_id is not set` | The pipeline was created by hand, not by the run notebook | Run `nb_create_run_dlt_pipeline` for that id; it sets the pipeline configuration |
| Error about a Spark setting not available | Serverless allows only some Spark settings | Override that key in `spark_configuration`, or remove it from `DEFAULT_SPARK_CONFIGURATION` |
| `TIMED_OUT` | The run took longer than `timeout_minutes` | Raise `timeout_minutes` in `pipeline_settings` |
| `Audit not written` warning | The job cannot read the pipeline event log | Run the job as the pipeline owner |
| Two pipelines for one source | `source_system` or `file_name` changed, so the name changed | Delete the pipeline with the old name |
| Every run is a full refresh | `full_refresh` left `true` | Set it back to `false` |
| `source_object_settings.schema is not a valid schema` | The schema text has a typo, e.g. a column without a type | Write it as `name TYPE, name TYPE`; put names with spaces in backticks |
| Auto Loader error about `addNewColumns` with a schema | `file_options` sets `cloudFiles.schemaEvolutionMode = addNewColumns` and the row has a `schema` | Remove that option (the framework leaves it out), or use `rescue` |
| Columns hold the wrong values, or many NULLs, after adding a `schema` | CSV is matched by position and the schema order or types differ from the file | Compare with the columns the form prints; fix the order or types; values that did not fit are in `_rescued_data` |
| `code file not found` / `root folder not found` | `code_path` or `root_path` points to the old place | Update `pipeline_settings` with the folder where `dlt_files/` now is |

