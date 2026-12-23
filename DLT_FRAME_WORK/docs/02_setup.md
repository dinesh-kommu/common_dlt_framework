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
