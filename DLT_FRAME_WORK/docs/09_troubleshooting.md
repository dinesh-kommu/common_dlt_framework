# Troubleshooting

Most problems show up as an `ERROR` line in the notebook output or as `error_message` / `error_details` in the audit table (see [07_checks_and_audit](07_checks_and_audit.md)).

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
