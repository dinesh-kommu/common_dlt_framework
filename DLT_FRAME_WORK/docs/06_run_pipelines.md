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

0. Checks the row (see [07_checks_and_audit](07_checks_and_audit.md)). A row with errors is not run and is saved in the audit table as `INVALID`.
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
