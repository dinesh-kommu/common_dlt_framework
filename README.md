# Common DLT Framework

A metadata-driven framework for Databricks that loads files into bronze and silver Delta tables with Spark Declarative Pipelines (formerly Delta Live Tables, DLT).

You add **one row to a control table** for each source. The framework then checks the row, creates or updates the pipeline, runs it, and records the result. A new source needs no new pipeline code.

> One control table row = one source folder = one silver table = one pipeline

## Features

- **Incremental or full loads:** Auto Loader for new files, or the latest file compared with silver as a snapshot
- **SCD Type 1 and Type 2:** loaded with AUTO CDC; Type 2 adds a version only when business data changes
- **Data quality rules:** `expect`, `drop` or `fail`, with dropped rows kept in a quarantine table
- **Transformations:** drop, rename or SQL expression, set in the control table
- **Metadata checks:** a row with errors is not run and is recorded as `INVALID`
- **Run handling:** retries, a timeout, and waiting when the pipeline is already running
- **Audit table:** status, row counts and errors for every run

## How it works

```mermaid
flowchart TD
    M[Master notebook] -->|once per active id| R[nb_create_run_dlt_pipeline]
    C[(Control table)] --> M
    C --> R
    R -->|create or update, then run| P[Pipeline: pipeline_entry.py]
    R -->|status, rows, errors| A[(Audit table)]
    F[Landing files] --> P
    P --> B[(Bronze)]
    P -->|rows failing drop rules| Q[(Quarantine)]
    B --> S[(Silver: SCD 1 or 2)]
```

1. The master notebook reads all rows with `is_active = 1`.
2. For each row, `nb_create_run_dlt_pipeline` checks the metadata and creates or updates the pipeline.
3. The pipeline runs `pipeline_entry.py`, which reads the same row and defines the bronze, quarantine and silver tables.
4. The notebook waits for the run to end and writes the result to the audit table.

## Repository structure

```text
DLT_FRAME_WORK/
├── dlt_files/                          code that runs inside every pipeline
│   ├── pipeline_entry.py               reads the control row and starts the flow
│   └── common_functions.py             bronze, quarantine and silver functions
├── orchestration/                      notebooks
│   ├── nb_setup_control_tables.py      run once: schemas, control and audit tables
│   ├── nb_create_run_dlt_pipeline.py   check, create or update, run and audit
│   ├── nb_master_run.py                run all active rows, saving job ids in the audit
│   └── nb_master_run_all.py            run all active rows, without job ids
├── sql_files/                          setup, sample rows, checks and changes
├── docs/                               detailed guide, one file per topic
└── DLT_framework_guide.md              the same guide in one file
```

## Prerequisites

- A Databricks workspace with Unity Catalog and Declarative Pipelines
- Serverless compute (the default), or a cluster definition in `pipeline_settings`
- An existing catalog, and permission to create schemas, tables and pipelines in it
- A Unity Catalog volume holding the source files, with at least one file before the first run

## Quick start

### 1. Upload the code

Put `dlt_files/` and `orchestration/` in your workspace. Keep the files inside each folder together.

### 2. Create the control and audit tables

Run `orchestration/nb_setup_control_tables` and set the `catalog` widget to your catalog. It is safe to run again: existing rows are kept and only missing columns are added.

### 3. Add a source

Replace the values in `< >`, then run:

```sql
INSERT INTO <catalog>.control.main_control_table
(id, source_system, source_object_settings, sink_object_settings, transformation_settings,
 data_quality_rules_settings, load_settings, pipeline_settings, is_active)
VALUES (
 1,
 'insurance',
 '{"file_path": "/Volumes/<catalog>/landing/landing_zone/claims/", "file_format": "csv", "file_options": {"header": "true"}}',
 '{"unity_catalog_name": "<catalog>", "schema_name": "silver", "table_name": "slv_insurance_claims"}',
 '[]',
 '[{"name": "claim_id_not_null", "constraint": "claim_id IS NOT NULL", "action": "drop"}]',
 '{"load_type": "incremental", "key_columns": ["policy_id", "claim_id"], "scd_type": 2}',
 '{"code_path": "/Workspace/<folder>/dlt_files/pipeline_entry.py", "root_path": "/Workspace/<folder>/dlt_files"}',
 1
);
```

### 4. Test one source

Run `orchestration/nb_create_run_dlt_pipeline` with `id = 1` and your `catalog`.

This creates the pipeline `dlt_insurance_slv_insurance_claims` and these tables:

| Layer | Table |
|---|---|
| Bronze | `<catalog>.bronze.bronze_slv_insurance_claims` |
| Quarantine (only with a `drop` rule) | `<catalog>.quarantine.bronze_slv_insurance_claims_quarantine` |
| Silver | `<catalog>.silver.slv_insurance_claims` |

### 5. Schedule all sources

Create a Databricks job that runs `orchestration/nb_master_run` with your `catalog` and these parameters, so each audit row links to its job run:

| Parameter | Value |
|---|---|
| `job_id` | `{{job.id}}` |
| `job_run_id` | `{{job.run_id}}` |
| `task_run_id` | `{{task.run_id}}` |

Optional parameters: `max_parallel` (default `1`, one after another) and `ids` (for example `2,4`, to run only those rows). If one source fails, the others still run and the job is marked failed at the end.

## Control table

| Column | What it holds |
|---|---|
| `id` | Unique number |
| `source_system` | Source name, used in the pipeline name |
| `source_object_settings` | Folder, file format, read options and optional schema |
| `sink_object_settings` | Silver catalog, schema and table |
| `transformation_settings` | List of `drop`, `rename` and `expr` steps |
| `data_quality_rules_settings` | List of rules |
| `load_settings` | Load type, key columns, SCD type, partition or cluster columns |
| `pipeline_settings` | Code path, compute, retries, timeout and Spark settings |
| `is_active` | `1` = run, `0` = skip |

**Common settings**

| Setting | Values | Default |
|---|---|---|
| `file_format` | `csv`, `json`, `parquet`, `avro`, `xml`, `text`, `orc` | required |
| `load_type` | `incremental`, `full` | required |
| `scd_type` | `1`, `2` | required |
| `intra_dedup` | `y`, `n` | `n` |
| `sequence_by` | Column that decides which record is newer | `record_ingestion_ts` |
| `retry_attempts` | 0 or more | `5` |
| `timeout_minutes` | More than 0 | `120` |
| `poll_minutes` | More than 0 | `5` |
| `full_refresh` | `true`, `false` | `false` |

**Data quality actions**

| Action | What happens to a failing row |
|---|---|
| `expect` | Kept, and the failure is counted |
| `drop` | Removed from bronze and saved in quarantine |
| `fail` | The pipeline run stops |

## Check the runs

```sql
SELECT id, pipeline_name, run_status, run_start_ts, duration_seconds,
       flow_name, rows_written, rows_upserted, rows_dropped, error_message
FROM <catalog>.control.pipeline_run_audit
ORDER BY run_start_ts DESC, flow_name
LIMIT 50;
```

| `run_status` | Meaning |
|---|---|
| `COMPLETED` | Finished. `error_count` above 0 means it recovered after a retry |
| `FAILED`, `CANCELED` | Did not finish; see `error_details` |
| `TIMED_OUT` | Stopped after `timeout_minutes` |
| `ALREADY_RUNNING` | Another run of the pipeline was still in progress after all start attempts |
| `INVALID` | The control table row failed the checks, so nothing was run |

## Good to know

- **Full refresh:** `full_refresh: true` applies to every run until you set it back to `false`. It rebuilds tables from the files still in the landing folder, so check that older files are there first.
- **CSV files:** only names ending in lowercase `.csv` are read. With your own `schema`, columns are matched by position.
- **Same file name uploaded again:** incremental loads skip it by default. Use a new file name.
- **Same key twice in one file:** both rows get the same `record_ingestion_ts`, so their order is unclear. Set `sequence_by` to a business timestamp column.
- **`filter_condition`:** this key in `load_settings` is not applied yet.

## Documentation

| Topic | Document |
|---|---|
| Overview and folders | [01_overview_and_folders.md](DLT_FRAME_WORK/docs/01_overview_and_folders.md) |
| Setup | [02_setup.md](DLT_FRAME_WORK/docs/02_setup.md) |
| Add a source | [03_insert_new_entry.md](DLT_FRAME_WORK/docs/03_insert_new_entry.md) |
| All control table settings | [04_control_table_reference.md](DLT_FRAME_WORK/docs/04_control_table_reference.md) |
| File format options | [05_file_format_settings.md](DLT_FRAME_WORK/docs/05_file_format_settings.md) |
| Run the pipelines | [06_run_pipelines.md](DLT_FRAME_WORK/docs/06_run_pipelines.md) |
| Checks and audit | [07_checks_and_audit.md](DLT_FRAME_WORK/docs/07_checks_and_audit.md) |
| Change, stop or refresh | [08_change_stop_refresh.md](DLT_FRAME_WORK/docs/08_change_stop_refresh.md) |
| Troubleshooting | [09_troubleshooting.md](DLT_FRAME_WORK/docs/09_troubleshooting.md) |
