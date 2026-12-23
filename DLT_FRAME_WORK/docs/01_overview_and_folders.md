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
| `orchestration/nb_build_control_entry` | One small form: fill 5 required values, add only the optional keys you need. Prints the INSERT script. See [03_insert_new_entry](03_insert_new_entry.md) |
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
| `nb_build_control_entry` | One small form: fill 5 required values, add only the optional keys you need. Prints the INSERT script. See [03_insert_new_entry](03_insert_new_entry.md) |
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
