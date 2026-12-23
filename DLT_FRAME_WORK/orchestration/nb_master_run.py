# Databricks notebook source
# MAGIC %md
# MAGIC ## nb_master_run_all
# MAGIC Master notebook. Schedule only this one.
# MAGIC
# MAGIC 1. Reads all active entries (`is_active = 1`) from the control table
# MAGIC 2. Runs `nb_create_run_dlt_pipeline` once per entry (`id` = that entry)
# MAGIC 3. `max_parallel` = how many entries run at the same time (1 = one after another, in id order)
# MAGIC 4. Shows one summary and fails if any entry did not complete
# MAGIC
# MAGIC Each entry still does its own checks, create / update, run, wait and audit.

# COMMAND ----------

import json
from datetime import datetime
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed

dbutils.widgets.text("catalog", "syk_dev")
dbutils.widgets.text("control_schema", "control")
dbutils.widgets.text("control_table", "main_control_table")
dbutils.widgets.text("audit_table", "pipeline_run_audit")
dbutils.widgets.text("max_parallel", "1")                                  # 1 = one after another
dbutils.widgets.text("ids", "")                                            # optional: "2,4" -> only these
dbutils.widgets.text("child_notebook", "./nb_create_run_dlt_pipeline")     # path of the run notebook
# filled by the job: set these task parameters to {{job.id}}, {{job.run_id}}, {{task.run_id}}
dbutils.widgets.text("job_id", "")
dbutils.widgets.text("job_run_id", "")
dbutils.widgets.text("task_run_id", "")

catalog        = dbutils.widgets.get("catalog").strip()
control_schema = dbutils.widgets.get("control_schema").strip()
control_table  = dbutils.widgets.get("control_table").strip()
audit_table    = dbutils.widgets.get("audit_table").strip()
max_parallel   = max(1, int(dbutils.widgets.get("max_parallel").strip() or "1"))
ids_filter     = [int(i) for i in dbutils.widgets.get("ids").split(",") if i.strip()]
child_notebook = dbutils.widgets.get("child_notebook").strip()
job_context    = {k: dbutils.widgets.get(k).strip() for k in ("job_id", "job_run_id", "task_run_id")}

CONTROL_TABLE_FULL = f"{catalog}.{control_schema}.{control_table}"
IST = ZoneInfo("Asia/Kolkata")

def log(message, level="INFO"):
    print(f"[{datetime.now(IST):%Y-%m-%d %H:%M:%S %Z}] [{level}] [master] {message}", flush=True)

# COMMAND ----------

# DBTITLE 1,Read all active entries
query = f"""
    SELECT id, source_system, sink_object_settings:table_name AS silver_table
    FROM {CONTROL_TABLE_FULL}
    WHERE is_active = 1
"""
if ids_filter:
    query += f" AND id IN ({', '.join(str(i) for i in ids_filter)})"

entries = spark.sql(query + " ORDER BY id").collect()
display(spark.sql(query + " ORDER BY id"))

if not entries:
    log(f"No active entries in {CONTROL_TABLE_FULL}", "WARN")
    dbutils.notebook.exit("No active entries")

log(f"{len(entries)} entries to run: {[e.id for e in entries]}, max_parallel={max_parallel}")
if job_context["job_run_id"]:
    log(f"job_id={job_context['job_id']}, job_run_id={job_context['job_run_id']}, task_run_id={job_context['task_run_id']}")
else:
    log("Not started by a job (job_run_id empty): job columns in the audit stay empty")

# COMMAND ----------

# DBTITLE 1,Run every entry
def run_entry(entry):
    '''Run nb_create_run_dlt_pipeline for one id. Returns a summary dict; never raises.'''
    start = datetime.now(IST)
    log(f"id={entry.id} ({entry.silver_table}): started")
    try:
        output = dbutils.notebook.run(
            child_notebook,
            0,                                   # no notebook timeout; each pipeline has timeout_minutes
            {
                "id": str(entry.id),
                "catalog": catalog,
                "control_schema": control_schema,
                "control_table": control_table,
                "audit_table": audit_table,
                **job_context,                   # job_id, job_run_id, task_run_id for the audit
            },
        )
        result = json.loads(output)[0] if output and output.startswith("[") else {}
        status = result.get("state", "COMPLETED")
        pipeline_name = result.get("pipeline_name")
        error = None
    except Exception as e:
        status, pipeline_name, error = "FAILED", None, str(e)[:1000]

    seconds = int((datetime.now(IST) - start).total_seconds())
    log(f"id={entry.id} ({entry.silver_table}): {status} in {seconds} seconds",
        "INFO" if status == "COMPLETED" else "ERROR")
    return {"id": entry.id, "silver_table": entry.silver_table, "pipeline_name": pipeline_name,
            "status": status, "duration_seconds": seconds, "error": error}


summary = []
if max_parallel == 1:
    for entry in entries:                        # one after another, in id order
        summary.append(run_entry(entry))
else:
    with ThreadPoolExecutor(max_workers=max_parallel) as pool:
        futures = [pool.submit(run_entry, entry) for entry in entries]
        for future in as_completed(futures):
            summary.append(future.result())

# COMMAND ----------

# DBTITLE 1,Summary
summary = sorted(summary, key=lambda r: r["id"])
display(spark.createDataFrame(
    [(r["id"], r["silver_table"], r["pipeline_name"], r["status"], r["duration_seconds"], r["error"]) for r in summary],
    "id int, silver_table string, pipeline_name string, status string, duration_seconds bigint, error string"))

failed = [r for r in summary if r["status"] != "COMPLETED"]
if failed:
    raise Exception(f"{len(failed)} of {len(summary)} entries did not complete: "
                    + ", ".join(f"id={r['id']} ({r['status']})" for r in failed)
                    + f". See {catalog}.{control_schema}.{audit_table} for details.")

log(f"All {len(summary)} entries completed")
