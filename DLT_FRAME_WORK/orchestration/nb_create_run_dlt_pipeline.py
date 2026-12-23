# Databricks notebook source
# MAGIC %md
# MAGIC ## nb_create_run_dlt_pipeline
# MAGIC One script for all DLT pipelines. Reads `syk_dev.control.main_control_table` and for each active row:
# MAGIC 0. Validates the row (JSON, required keys, allowed values, folder and code file exist, duplicates).
# MAGIC    A row with errors is not run; it is marked INVALID in the audit table.
# MAGIC 1. Builds the pipeline name: `dlt_<source_system>_<file_name>_<silver table name>`
# MAGIC    (`file_name` from source_object_settings, extension removed; left out when not given)
# MAGIC 2. Creates the pipeline if it does not exist, otherwise updates its settings
# MAGIC 3. Runs it and waits until it finishes (or the timeout is reached)
# MAGIC 4. Writes the run details to `syk_dev.control.pipeline_run_audit`
# MAGIC
# MAGIC Widgets:
# MAGIC - `id` empty -> all active rows, one after another (in id order)
# MAGIC - `id` = 3 -> only that row (use this with a For each task: `id = {{input}}`)
# MAGIC - `job_id`, `job_run_id`, `task_run_id` -> saved in the audit; filled by the master, or by a job
# MAGIC   that runs this notebook directly with `{{job.id}}`, `{{job.run_id}}`, `{{task.run_id}}`. Empty when run by hand.
# MAGIC
# MAGIC Full refresh comes only from the control table: `pipeline_settings.full_refresh`.

# COMMAND ----------

import json, re, time
from datetime import datetime
from pyspark.sql import functions as F
from zoneinfo import ZoneInfo
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("id", "")
dbutils.widgets.text("catalog", "syk_dev")
dbutils.widgets.text("control_schema", "control")
dbutils.widgets.text("control_table", "main_control_table")
dbutils.widgets.text("audit_table", "pipeline_run_audit")

run_id_filter = dbutils.widgets.get("id").strip()

# job details for the audit: passed by nb_master_run_all, or by the job itself
# ({{job.id}}, {{job.run_id}}, {{task.run_id}}); empty when the notebook is run by hand
dbutils.widgets.text("job_id", "")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("task_run_id", "")
JOB_ID      = dbutils.widgets.get("job_id").strip() or None
JOB_RUN_ID  = dbutils.widgets.get("job_run_id").strip() or None
TASK_RUN_ID = dbutils.widgets.get("task_run_id").strip() or None


def job_run_url():
    '''Link to the job run in this workspace, or None (run by hand, or workspace URL not available).'''
    if not (JOB_ID and JOB_RUN_ID):
        return None
    try:
        host = spark.conf.get("spark.databricks.workspaceUrl")
        return f"https://{host}/jobs/{JOB_ID}/runs/{JOB_RUN_ID}"
    except Exception:
        return None

JOB_RUN_URL = job_run_url()

# Control table location (also passed to the pipeline so pipeline_entry.py can read it)
CONTROL_CATALOG = dbutils.widgets.get("catalog").strip()
CONTROL_SCHEMA  = dbutils.widgets.get("control_schema").strip()
CONTROL_TABLE   = dbutils.widgets.get("control_table").strip()
CONTROL_TABLE_FULL = f"{CONTROL_CATALOG}.{CONTROL_SCHEMA}.{CONTROL_TABLE}"
AUDIT_TABLE = f"{CONTROL_CATALOG}.{CONTROL_SCHEMA}.{dbutils.widgets.get('audit_table').strip()}"

# Used when a key is missing in pipeline_settings
DEFAULT_PIPELINE_SETTINGS = {
    "serverless": True,
    "photon": True,
    "cluster": None,
    "retry_attempts": 5,      # pipeline retries, and tries to start when another run is in progress
    "timeout_minutes": 120,
    "poll_minutes": 5,       # how often the run status is checked (and the wait between start tries)
    "full_refresh": False,
    "code_path": None,        # required in the control table: pipeline code file
    "root_path": None,        # required in the control table: folder added to the Python path
    "spark_configuration": {},
}

# Spark settings added to every pipeline.
# A row can change any of them with the same key in pipeline_settings.spark_configuration.
DEFAULT_SPARK_CONFIGURATION = {
    "spark.sql.legacy.timeParserPolicy": "LEGACY",                 # old date/time parsing (e.g. dd-MM-yyyy)
    "spark.sql.adaptive.enabled": "true",                          # adaptive query execution
    "spark.sql.adaptive.coalescePartitions.enabled": "true",       # merge small shuffle partitions
    "spark.sql.adaptive.skewJoin.enabled": "true",                 # split skewed join partitions
    "spark.databricks.delta.schema.autoMerge.enabled": "true",     # mergeSchema for Delta writes / MERGE
}

# Allowed values used by the metadata validation
ALLOWED_FILE_FORMATS  = ("csv", "json", "parquet", "avro", "xml", "text", "orc")
ALLOWED_LOAD_TYPES    = ("incremental", "full", "fullload", "full_load")
ALLOWED_SCD_TYPES     = ("1", "2")
ALLOWED_YES_NO        = ("y", "n", "yes", "no", "true", "false")
ALLOWED_TRANSFORMS    = {"drop": ["column"], "rename": ["column", "new_name"], "expr": ["column", "expression"]}
ALLOWED_DQ_ACTIONS    = ("expect", "warn", "drop", "expect_or_drop", "fail", "expect_or_fail")

IST = ZoneInfo("Asia/Kolkata")
w = WorkspaceClient()


def log(message, level="INFO"):
    print(f"[{datetime.now(IST):%Y-%m-%d %H:%M:%S %Z}] [{level}] {message}", flush=True)

# COMMAND ----------

# DBTITLE 1,Functions
def read_control_rows():
    '''Active rows from the control table. Only the row given in the id widget, if set.'''
    query = f"""
        SELECT *
        FROM {CONTROL_TABLE_FULL}
        WHERE is_active = 1
    """
    if run_id_filter:
        query += f" AND id = {int(run_id_filter)}"
    rows = spark.sql(query + " ORDER BY id").collect()
    log(f"{len(rows)} active row(s) to run: {[r.id for r in rows]}")
    return rows


def clean_name_part(text):
    '''claims_2026.csv -> claims_2026 ; "Policy Data" -> policy_data'''
    text = re.sub(r"\.[A-Za-z0-9]+$", "", str(text).strip())         # drop the file extension
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def pipeline_name(source_system, file_name, table_name):
    '''dlt_<source_system>_<file_name>_<silver table>; without file_name: dlt_<source_system>_<silver table>'''
    parts = [source_system, file_name, table_name]
    return "dlt_" + "_".join(clean_name_part(p) for p in parts if p and clean_name_part(p))


def parse_json(value, column, expected_type, errors):
    '''json.loads with a readable error. Returns None when the text is not valid.'''
    if value is None or str(value).strip() == "":
        errors.append(f"{column} is empty")
        return None
    try:
        parsed = json.loads(value)
    except Exception as e:
        errors.append(f"{column} is not valid JSON: {e}")
        return None
    if not isinstance(parsed, expected_type):
        errors.append(f"{column} must be a JSON {'list' if expected_type is list else 'object'}")
        return None
    return parsed


def path_exists(path):
    try:
        dbutils.fs.ls(path)
        return True
    except Exception:
        return False


def validate_row(row, all_rows):
    '''Check one control table row before creating the pipeline.
    Returns (errors, warnings). Any error -> the row is not run.'''
    errors, warnings = [], []

    # ---------- id / source_system ----------
    if row.id is None:
        errors.append("id is empty")
    if not row.source_system or not str(row.source_system).strip():
        errors.append("source_system is empty")
    elif not str(row.source_system).replace("_", "").isalnum():
        errors.append(f"source_system '{row.source_system}' must have only letters, numbers and _")

    # ---------- source_object_settings ----------
    source = parse_json(row.source_object_settings, "source_object_settings", dict, errors)
    if source is not None:
        if not source.get("file_path"):
            errors.append("source_object_settings.file_path is missing")
        elif not path_exists(source["file_path"]):
            errors.append(f"source folder not found: {source['file_path']}")
        if "file_name" in source and not isinstance(source["file_name"], str):
            errors.append("source_object_settings.file_name must be text, e.g. claims")
        schema_ddl = source.get("schema")
        if schema_ddl not in (None, ""):
            if not isinstance(schema_ddl, str):
                errors.append('source_object_settings.schema must be text, e.g. "customer_id INT, customer_name STRING"')
            else:
                try:
                    spark.createDataFrame([], schema_ddl)          # parses the DDL, reads no data
                except Exception as e:
                    errors.append(f"source_object_settings.schema is not a valid schema: {str(e).splitlines()[0][:200]}")
        if str(source.get("file_format", "")).lower() not in ALLOWED_FILE_FORMATS:
            errors.append(f"source_object_settings.file_format must be one of {ALLOWED_FILE_FORMATS}")
        if "file_options" in source and not isinstance(source["file_options"], dict):
            errors.append("source_object_settings.file_options must be a JSON object")

    # ---------- sink_object_settings ----------
    sink = parse_json(row.sink_object_settings, "sink_object_settings", dict, errors)
    if sink is not None:
        for key in ("unity_catalog_name", "schema_name", "table_name"):
            if not sink.get(key):
                errors.append(f"sink_object_settings.{key} is missing")

    # ---------- transformation_settings ----------
    transforms = parse_json(row.transformation_settings or "[]", "transformation_settings", list, errors)
    for i, t in enumerate(transforms or []):
        t_type = t.get("type") if isinstance(t, dict) else None
        if t_type not in ALLOWED_TRANSFORMS:
            errors.append(f"transformation_settings[{i}].type must be one of {list(ALLOWED_TRANSFORMS)}")
            continue
        for key in ALLOWED_TRANSFORMS[t_type]:
            if not t.get(key):
                errors.append(f"transformation_settings[{i}] ({t_type}) needs '{key}'")

    # ---------- data_quality_rules_settings ----------
    rules = parse_json(row.data_quality_rules_settings or "[]", "data_quality_rules_settings", list, errors)
    rule_names = []
    for i, r in enumerate(rules or []):
        if not isinstance(r, dict):
            errors.append(f"data_quality_rules_settings[{i}] must be a JSON object")
            continue
        for key in ("name", "constraint", "action"):
            if not r.get(key):
                errors.append(f"data_quality_rules_settings[{i}] needs '{key}'")
        if r.get("action") and str(r["action"]).strip().lower() not in ALLOWED_DQ_ACTIONS:
            errors.append(f"data_quality_rules_settings[{i}].action must be expect, drop or fail")
        rule_names.append(r.get("name"))
    duplicate_rules = {n for n in rule_names if n and rule_names.count(n) > 1}
    if duplicate_rules:
        errors.append(f"duplicate data quality rule names: {sorted(duplicate_rules)}")

    # ---------- load_settings ----------
    load = parse_json(row.load_settings, "load_settings", dict, errors)
    if load is not None:
        if str(load.get("load_type", "")).lower() not in ALLOWED_LOAD_TYPES:
            errors.append("load_settings.load_type must be incremental or full")
        if not isinstance(load.get("key_columns"), list) or not load.get("key_columns"):
            errors.append("load_settings.key_columns must be a non-empty list")
        if str(load.get("scd_type", "")) not in ALLOWED_SCD_TYPES:
            errors.append("load_settings.scd_type must be 1 or 2")
        if "intra_dedup" in load and str(load["intra_dedup"]).lower() not in ALLOWED_YES_NO:
            errors.append("load_settings.intra_dedup must be y or n")
        for key in ("partition_cols", "zorders"):
            if key in load and not isinstance(load[key], list):
                errors.append(f"load_settings.{key} must be a list")
        if "z_orders" in load:
            warnings.append("load_settings has 'z_orders' - the framework reads 'zorders', so it is ignored")

    # ---------- pipeline_settings ----------
    ps_row = parse_json(row.pipeline_settings or "{}", "pipeline_settings", dict, errors)
    if ps_row is not None:
        unknown = set(ps_row) - set(DEFAULT_PIPELINE_SETTINGS)
        if unknown:
            warnings.append(f"pipeline_settings has unknown keys (ignored): {sorted(unknown)}")
        ps = {**DEFAULT_PIPELINE_SETTINGS, **ps_row}
        for key in ("serverless", "photon", "full_refresh"):
            if not isinstance(ps[key], bool):
                errors.append(f"pipeline_settings.{key} must be true or false")
        if not ps["serverless"] and not isinstance(ps["cluster"], dict):
            errors.append("pipeline_settings.cluster is needed when serverless is false")
        if not isinstance(ps["retry_attempts"], int) or ps["retry_attempts"] < 0:
            errors.append("pipeline_settings.retry_attempts must be a number 0 or more")
        if not isinstance(ps["timeout_minutes"], int) or ps["timeout_minutes"] <= 0:
            errors.append("pipeline_settings.timeout_minutes must be a number more than 0")
        if not isinstance(ps["poll_minutes"], (int, float)) or ps["poll_minutes"] <= 0:
            errors.append("pipeline_settings.poll_minutes must be a number more than 0")
        if not isinstance(ps["spark_configuration"], dict):
            errors.append("pipeline_settings.spark_configuration must be a JSON object")
        for key, what in (("code_path", "code file"), ("root_path", "root folder")):
            if not ps[key]:
                errors.append(f"pipeline_settings.{key} is missing")
                continue
            try:
                w.workspace.get_status(ps[key])
            except Exception:
                errors.append(f"{what} not found: {ps[key]}")
        if ps["full_refresh"] is True:
            warnings.append("full_refresh is true - set it back to false after this run")

    # ---------- duplicates with other active rows ----------
    if sink is not None and source is not None and row.source_system:
        my_target = f"{sink.get('unity_catalog_name')}.{sink.get('schema_name')}.{sink.get('table_name')}"
        my_name = pipeline_name(row.source_system, source.get("file_name"), sink.get("table_name"))
        for other in all_rows:
            if other.id == row.id:
                continue
            try:
                o_sink = json.loads(other.sink_object_settings)
                o_source = json.loads(other.source_object_settings)
            except Exception:
                continue
            o_target = f"{o_sink.get('unity_catalog_name')}.{o_sink.get('schema_name')}.{o_sink.get('table_name')}"
            o_name = pipeline_name(other.source_system, o_source.get("file_name"), o_sink.get("table_name"))
            if o_target == my_target:
                errors.append(f"silver table {my_target} is also used by id={other.id}")
            if o_name == my_name:
                errors.append(f"pipeline name {my_name} is also used by id={other.id}")

    return errors, warnings


AUDIT_SCHEMA = (
    "id int, pipeline_name string, pipeline_id string, update_id string, action string, "
    "full_refresh boolean, run_status string, run_start_ts timestamp, run_end_ts timestamp, "
    "duration_seconds bigint, flow_name string, flow_status string, rows_written bigint, "
    "rows_upserted bigint, rows_deleted bigint, rows_dropped bigint, error_message string, "
    "start_attempts int, error_count int, error_details string")


def save_audit(df):
    '''Append to the audit table, with the job details of this run.
    mergeSchema adds new audit columns to an older table.'''
    (df.withColumn("job_id", F.lit(JOB_ID).cast("string"))
       .withColumn("job_run_id", F.lit(JOB_RUN_ID).cast("string"))
       .withColumn("task_run_id", F.lit(TASK_RUN_ID).cast("string"))
       .withColumn("job_run_url", F.lit(JOB_RUN_URL).cast("string"))
       .selectExpr("*", "current_timestamp() AS audit_ts")
       .write.mode("append").option("mergeSchema", "true").saveAsTable(AUDIT_TABLE))


def write_invalid_audit(row_id, errors):
    '''Audit row for a control table row that failed validation (pipeline not run).'''
    now = datetime.now(IST).replace(tzinfo=None)
    details = json.dumps([{"time": now_text(), "message": e} for e in errors])
    save_audit(spark.createDataFrame(
        [(row_id, None, None, None, None, None, "INVALID", now, now, 0,
          None, None, 0, 0, 0, 0, "; ".join(errors)[:4000], 0, len(errors), details)],
        AUDIT_SCHEMA))


def build_pipeline(row):
    '''Pipeline name and the settings (API body) for one control table row.'''
    sink = json.loads(row.sink_object_settings)
    source = json.loads(row.source_object_settings)
    ps = {**DEFAULT_PIPELINE_SETTINGS, **json.loads(row.pipeline_settings or "{}")}

    name = pipeline_name(row.source_system, source.get("file_name"), sink["table_name"])

    body = {
        "name": name,
        "catalog": sink["unity_catalog_name"],
        "schema": sink["schema_name"],
        "continuous": False,
        "development": False,
        "channel": "CURRENT",
        "photon": ps["photon"],
        "root_path": ps["root_path"],
        "configuration": {
            "metadata_id":     str(row.id),
            "control_catalog": CONTROL_CATALOG,
            "control_schema":  CONTROL_SCHEMA,
            "control_table":   CONTROL_TABLE,
            "pipelines.numUpdateRetryAttempts": str(ps["retry_attempts"]),
            **DEFAULT_SPARK_CONFIGURATION,                                       # defaults first
            **{k: str(v) for k, v in ps["spark_configuration"].items()},         # row values win
        },
        "libraries": [{"file": {"path": ps["code_path"]}}],
    }

    if ps["serverless"]:
        body["serverless"] = True
    else:
        body["serverless"] = False
        body["clusters"] = [ps["cluster"]]

    return name, body, ps


def create_or_update(name, body):
    '''Create the pipeline if no pipeline has this name, else update its settings.'''
    existing = [p.pipeline_id for p in w.pipelines.list_pipelines(filter=f"name LIKE '{name}'")
                if p.name == name]
    if existing:
        pipeline_id = existing[0]
        w.api_client.do("PUT", f"/api/2.0/pipelines/{pipeline_id}", body={**body, "id": pipeline_id})
        return pipeline_id, "UPDATED"
    pipeline_id = w.api_client.do("POST", "/api/2.0/pipelines", body=body)["pipeline_id"]
    return pipeline_id, "CREATED"


TERMINAL_STATES = ("COMPLETED", "FAILED", "CANCELED")


def now_text():
    return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")


def ist_text(ts):
    '''Event log timestamp (in the Spark session time zone, usually UTC) -> IST text, same format as now_text.'''
    if ts.tzinfo is None:
        try:
            session_tz = ZoneInfo(spark.conf.get("spark.sql.session.timeZone"))
        except Exception:
            session_tz = ZoneInfo("UTC")
        ts = ts.replace(tzinfo=session_tz)
    return ts.astimezone(IST).strftime("%Y-%m-%d %H:%M:%S")


def is_already_running(error):
    '''True when the start was refused because the pipeline already has a run in progress.'''
    text = str(error).lower()
    if "resource_conflict" in text or "active update" in text:
        return True
    return "already" in text and ("running" in text or "in progress" in text or "active" in text)


def running_update_id(pipeline_id):
    '''The run (update) still in progress on this pipeline, or None.'''
    try:
        info = w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}")
        for u in info.get("latest_updates", []):
            if u.get("state") not in TERMINAL_STATES:
                return u.get("update_id")
    except Exception:
        pass
    return None


def start_with_retry(name, pipeline_id, full_refresh, retry_attempts, poll_minutes, notes):
    '''Start a run. If another run is already in progress: note it, wait poll_minutes, try again,
    up to retry_attempts more times. Returns (update_id or None, number of start attempts).'''
    attempt = 0
    while True:
        attempt += 1
        try:
            update_id = w.api_client.do("POST", f"/api/2.0/pipelines/{pipeline_id}/updates",
                                        body={"full_refresh": full_refresh})["update_id"]
            log(f"{name}: started run {update_id} (full_refresh={full_refresh}, start attempt {attempt})")
            return update_id, attempt
        except Exception as e:
            if not is_already_running(e):
                raise
            other = running_update_id(pipeline_id)
            if attempt > retry_attempts:
                message = (f"start attempt {attempt}: run {other} still in progress, "
                           f"gave up after {retry_attempts} retries")
                notes.append({"time": now_text(), "message": message})
                log(f"{name}: {message}", "ERROR")
                return None, attempt
            message = (f"start attempt {attempt}: run {other} already in progress, "
                       f"waiting {poll_minutes} min before retry {attempt} of {retry_attempts}")
            notes.append({"time": now_text(), "message": message})
            log(f"{name}: {message}", "WARN")
            time.sleep(poll_minutes * 60)


def run_and_wait(name, pipeline_id, full_refresh, ps, notes):
    '''Start one run (waiting while another run is in progress), then check it every poll_minutes
    until it ends. The pipeline retries failures itself (retry_attempts); this waits for the final state.
    Stops the pipeline at timeout_minutes. Returns (update_id, state, start attempts).'''
    update_id, attempts = start_with_retry(name, pipeline_id, full_refresh,
                                           ps["retry_attempts"], ps["poll_minutes"], notes)
    if update_id is None:
        return None, "ALREADY_RUNNING", attempts

    deadline = time.time() + ps["timeout_minutes"] * 60
    while True:
        state = w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/updates/{update_id}")["update"]["state"]
        if state in TERMINAL_STATES:
            log(f"{name}: {state}")
            return update_id, state, attempts
        if time.time() >= deadline:
            w.pipelines.stop(pipeline_id)
            message = f"did not finish in {ps['timeout_minutes']} minutes, pipeline stopped"
            notes.append({"time": now_text(), "message": message})
            log(f"{name}: {message}", "ERROR")
            return update_id, "TIMED_OUT", attempts
        wait = min(ps["poll_minutes"] * 60, max(0, deadline - time.time()))
        log(f"{name}: {state}, next check in {round(wait / 60, 1)} min")
        time.sleep(wait)


def write_audit(row_id, name, pipeline_id, update_id, action, full_refresh, state, run_start, run_end,
                attempts, notes):
    '''One audit row per table loaded in this run, from the pipeline event log.
    Every error of the run (also errors the pipeline recovered from with its retries)
    goes into error_details; error_message is the first one. Returns the number of errors.'''
    flow_schema = ("flow_name string, flow_status string, rows_written bigint, rows_upserted bigint, "
                   "rows_deleted bigint, rows_dropped bigint")
    errors = list(notes)

    if update_id:
        flows = spark.sql(f"""
            SELECT origin.flow_name AS flow_name,
                   max_by(details:flow_progress.status::string, timestamp) AS flow_status,
                   sum(coalesce(details:flow_progress.metrics.num_output_rows::bigint, 0))      AS rows_written,
                   sum(coalesce(details:flow_progress.metrics.num_upserted_rows::bigint, 0))    AS rows_upserted,
                   sum(coalesce(details:flow_progress.metrics.num_deleted_rows::bigint, 0))     AS rows_deleted,
                   sum(coalesce(details:flow_progress.data_quality.dropped_records::bigint, 0)) AS rows_dropped
            FROM event_log('{pipeline_id}')
            WHERE origin.update_id = '{update_id}' AND event_type = 'flow_progress'
            GROUP BY origin.flow_name
        """)
        for e in spark.sql(f"""
                SELECT timestamp, message FROM event_log('{pipeline_id}')
                WHERE origin.update_id = '{update_id}' AND level = 'ERROR'
                ORDER BY timestamp
            """).collect():
            errors.append({"time": ist_text(e.timestamp), "message": e.message})
        errors.sort(key=lambda x: x["time"])                # one time line, all in IST
    else:
        flows = spark.createDataFrame([], flow_schema)

    if flows.isEmpty():   # run failed or never started -> still one audit row
        flows = spark.createDataFrame([(None, None, 0, 0, 0, 0)], flow_schema)

    error_message = errors[0]["message"][:4000] if errors else None
    error_details = json.dumps(errors) if errors else None
    if state == "COMPLETED" and errors:
        log(f"{name}: completed, with {len(errors)} error(s) on the way (saved in error_details)", "WARN")

    run_df = spark.createDataFrame(
        [(row_id, name, pipeline_id, update_id, action, full_refresh, state,
          run_start.replace(tzinfo=None), run_end.replace(tzinfo=None),
          int((run_end - run_start).total_seconds()), error_message, attempts, len(errors), error_details)],
        "id int, pipeline_name string, pipeline_id string, update_id string, action string, "
        "full_refresh boolean, run_status string, run_start_ts timestamp, run_end_ts timestamp, "
        "duration_seconds bigint, error_message string, start_attempts int, error_count int, error_details string")

    save_audit(run_df.crossJoin(flows).selectExpr(
        "id", "pipeline_name", "pipeline_id", "update_id", "action", "full_refresh",
        "run_status", "run_start_ts", "run_end_ts", "duration_seconds",
        "flow_name", "flow_status", "rows_written", "rows_upserted", "rows_deleted",
        "rows_dropped", "error_message", "start_attempts", "error_count", "error_details"))
    log(f"{name}: audit written to {AUDIT_TABLE}")
    return len(errors)

# COMMAND ----------

# DBTITLE 1,Create / update and run every pipeline
results = []

# all active rows, used to find duplicate silver tables / pipeline names
all_active_rows = spark.sql(f"SELECT * FROM {CONTROL_TABLE_FULL} WHERE is_active = 1").collect()

log(f"job_id={JOB_ID}, job_run_id={JOB_RUN_ID}, task_run_id={TASK_RUN_ID}, job run: {JOB_RUN_URL}"
    if JOB_RUN_ID else "Run by hand (no job_run_id): job columns in the audit stay empty")

for row in read_control_rows():
    name, pipeline_id, state, error_count = None, None, "ERROR", None

    # ---------- validate metadata first ----------
    errors, warnings = validate_row(row, all_active_rows)
    for warning in warnings:
        log(f"id={row.id}: {warning}", "WARN")
    if errors:
        for error in errors:
            log(f"id={row.id}: {error}", "ERROR")
        try:
            write_invalid_audit(row.id, errors)
        except Exception as e:
            log(f"id={row.id}: audit not written: {e}", "WARN")
        results.append((row.id, None, None, "INVALID", len(errors)))
        continue
    log(f"id={row.id}: metadata is valid")

    try:
        name, body, ps = build_pipeline(row)
        log(f"id={row.id}: pipeline {name}\n{json.dumps(body, indent=2)}")

        pipeline_id, action = create_or_update(name, body)
        log(f"{name}: {action} ({pipeline_id})")

        full_refresh = bool(ps["full_refresh"])          # from pipeline_settings in the control table
        notes = []                                         # errors seen before / around the run
        run_start = datetime.now(IST)
        update_id, state, attempts = run_and_wait(name, pipeline_id, full_refresh, ps, notes)
        run_end = datetime.now(IST)
        log(f"{name}: finished with {state} in {int((run_end - run_start).total_seconds())} seconds")

        try:
            error_count = write_audit(row.id, name, pipeline_id, update_id, action, full_refresh, state,
                                      run_start, run_end, attempts, notes)
        except Exception as e:
            log(f"{name}: audit not written: {e}", "WARN")    # audit problem must not hide the run result

    except Exception as e:
        log(f"id={row.id}: {e}", "ERROR")

    results.append((row.id, name, pipeline_id, state, error_count))

# COMMAND ----------

# DBTITLE 1,Summary
display(spark.createDataFrame(results, "id int, pipeline_name string, pipeline_id string, state string, error_count int"))

failed = [r for r in results if r[3] != "COMPLETED"]
if failed:
    raise Exception(f"{len(failed)} pipeline(s) did not complete: {failed}")

log("All pipelines completed")

# return the result to the master notebook (nb_master_run_all)
dbutils.notebook.exit(json.dumps([{"id": r[0], "pipeline_name": r[1], "pipeline_id": r[2], "state": r[3],
                                   "error_count": r[4]} for r in results]))
