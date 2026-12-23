# DLT framework

One control table drives everything: you insert one row per source, run one notebook, and the framework creates, runs and records a DLT pipeline for that row.

Want everything in one file? Open [DLT_framework_guide.md](DLT_framework_guide.md): all documents below, one after another.

## Read in this order

| Step | Document | What it covers |
|---|---|---|
| 1 | [Overview and folders](docs/01_overview_and_folders.md) | What is in each folder, where to put the files, where the tables are created |
| 2 | [Setup](docs/02_setup.md) | Once: schemas, control table, audit table |
| 3 | [Insert a new entry](docs/03_insert_new_entry.md) | The form that prints the INSERT script, and writing it by hand |
| 4 | [Run the pipelines](docs/06_run_pipelines.md) | Master notebook, one id, scheduled job, wait when busy, 15-minute checks |
| 5 | [Checks and audit](docs/07_checks_and_audit.md) | What is checked, the audit table, queries |

## Look up when needed

| Document | What it covers |
|---|---|
| [Control table reference](docs/04_control_table_reference.md) | Every column and JSON key, with defaults |
| [File format settings](docs/05_file_format_settings.md) | Your own `schema` or detected types; `file_options` for csv, json, parquet, avro, orc, xml, text and Auto Loader |
| [Change, stop, full refresh, remove](docs/08_change_stop_refresh.md) | UPDATE examples for every setting |
| [Troubleshooting](docs/09_troubleshooting.md) | What you see, why, and the fix |

## Quick start

1. Upload `dlt_files/` and `orchestration/` to the workspace (see [Overview and folders](docs/01_overview_and_folders.md)).
2. Run `sql_files/01` to `03` in the SQL editor, or the notebook `orchestration/nb_setup_control_tables`.
3. Fill the form in `orchestration/nb_build_control_entry`, run the INSERT it prints.
4. Run `orchestration/nb_create_run_dlt_pipeline` with that `id` to test.
5. Schedule `orchestration/nb_master_run_all` as a job.
