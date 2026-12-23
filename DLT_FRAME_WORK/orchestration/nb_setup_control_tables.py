# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## nb_setup_control_tables
# MAGIC Creates the schemas and tables the framework needs. Safe to run again.
# MAGIC
# MAGIC 1. Creates the schemas (control + bronze, quarantine, silver ...) if they do not exist
# MAGIC 2. Creates the control table and the run audit table if they do not exist
# MAGIC 3. If a table already exists, adds only the missing columns (existing data is kept)
# MAGIC 4. Optional: inserts / updates the sample rows (ids 2, 3, 4)
# MAGIC
# MAGIC All names come from the widgets.

# COMMAND ----------

import json
from datetime import datetime
from zoneinfo import ZoneInfo

dbutils.widgets.text("catalog", "syk_dev")
dbutils.widgets.text("control_schema", "control")
dbutils.widgets.text("control_table", "main_control_table")
dbutils.widgets.text("audit_table", "pipeline_run_audit")
dbutils.widgets.text("data_schemas", "bronze,quarantine,silver")      # comma separated
dbutils.widgets.dropdown("insert_sample_rows", "no", ["no", "yes"])
# paths saved in pipeline_settings of the sample rows
dbutils.widgets.text("code_path", "/Workspace/Users/dineshkommu1@gmail.com/final_project/final_functions/pipeline_entry.py")
dbutils.widgets.text("root_path", "/Workspace/Users/dineshkommu1@gmail.com/final_project")

code_path          = dbutils.widgets.get("code_path").strip()
root_path          = dbutils.widgets.get("root_path").strip()
catalog            = dbutils.widgets.get("catalog").strip()
control_schema     = dbutils.widgets.get("control_schema").strip()
control_table      = dbutils.widgets.get("control_table").strip()
audit_table        = dbutils.widgets.get("audit_table").strip()
data_schemas       = [s.strip() for s in dbutils.widgets.get("data_schemas").split(",") if s.strip()]
insert_sample_rows = dbutils.widgets.get("insert_sample_rows") == "yes"

CONTROL_TABLE_FULL = f"{catalog}.{control_schema}.{control_table}"
AUDIT_TABLE_FULL   = f"{catalog}.{control_schema}.{audit_table}"

IST = ZoneInfo("Asia/Kolkata")

def log(message, level="INFO"):
    print(f"[{datetime.now(IST):%Y-%m-%d %H:%M:%S %Z}] [{level}] {message}", flush=True)

log(f"catalog={catalog}, control={catalog}.{control_schema}, control_table={CONTROL_TABLE_FULL}, "
    f"audit_table={AUDIT_TABLE_FULL}, data_schemas={data_schemas}")

# COMMAND ----------

# DBTITLE 1,Table columns (name, type, comment)
CONTROL_TABLE_COLUMNS = [
    ("id",                          "INT",    "Unique number for the row"),
    ("source_system",               "STRING", "Source name, used in pipeline name dlt_<source_system>_<silver table>"),
    ("source_object_settings",      "STRING", "JSON: file_path, file_name, schema, file_format, file_options"),
    ("sink_object_settings",        "STRING", "JSON: unity_catalog_name, schema_name, table_name"),
    ("transformation_settings",     "STRING", "JSON list: drop / rename / expr"),
    ("data_quality_rules_settings", "STRING", "JSON list: expect / drop / fail rules"),
    ("load_settings",               "STRING", "JSON: load_type, key_columns, scd_type, sequence_by ..."),
    ("pipeline_settings",           "STRING", "JSON: code_path, root_path, serverless, photon, retry_attempts, timeout_minutes ..."),
    ("is_active",                   "INT",    "1 = run, 0 = skip"),
]

AUDIT_TABLE_COLUMNS = [
    ("id",               "INT",       "id from the control table"),
    ("pipeline_name",    "STRING",    "DLT pipeline name"),
    ("pipeline_id",      "STRING",    "DLT pipeline id"),
    ("update_id",        "STRING",    "One pipeline run"),
    ("action",           "STRING",    "CREATED / UPDATED"),
    ("full_refresh",     "BOOLEAN",   "Run was a full refresh"),
    ("run_status",       "STRING",    "COMPLETED / FAILED / CANCELED / TIMED_OUT"),
    ("run_start_ts",     "TIMESTAMP", "Run start"),
    ("run_end_ts",       "TIMESTAMP", "Run end"),
    ("duration_seconds", "BIGINT",    "Run time in seconds"),
    ("flow_name",        "STRING",    "Table loaded in the run (bronze, quarantine, silver)"),
    ("flow_status",      "STRING",    "Last status of that table load"),
    ("rows_written",     "BIGINT",    "Rows written to that table"),
    ("rows_upserted",    "BIGINT",    "Rows inserted or updated (silver)"),
    ("rows_deleted",     "BIGINT",    "Rows deleted"),
    ("rows_dropped",     "BIGINT",    "Rows removed by drop rules (see quarantine table)"),
    ("error_message",    "STRING",    "First error of the run"),
    ("start_attempts",   "INT",       "Tries to start the run (more than 1 = another run was in progress)"),
    ("error_count",      "INT",       "Number of errors in the run, also when it completed in the end"),
    ("error_details",    "STRING",    "JSON list of every error: time and message"),
    ("audit_ts",         "TIMESTAMP", "When this audit row was written"),
]

# COMMAND ----------

# DBTITLE 1,Functions
def create_schema(schema_name):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema_name}`")
    log(f"Schema ready: {catalog}.{schema_name}")


def create_or_add_columns(table_full_name, columns, table_comment):
    '''Create the table if it does not exist. If it exists, add only the missing columns.'''
    if not spark.catalog.tableExists(table_full_name):
        column_sql = ",\n    ".join(f"`{name}` {dtype} COMMENT '{comment}'" for name, dtype, comment in columns)
        spark.sql(f"""
            CREATE TABLE {table_full_name} (
                {column_sql}
            )
            COMMENT '{table_comment}'
            CLUSTER BY AUTO
        """)
        log(f"Table created: {table_full_name}")
        return

    existing = [c.lower() for c in spark.table(table_full_name).columns]
    missing = [(name, dtype, comment) for name, dtype, comment in columns if name.lower() not in existing]
    if not missing:
        log(f"Table exists, no change needed: {table_full_name}")
        return

    add_sql = ", ".join(f"`{name}` {dtype} COMMENT '{comment}'" for name, dtype, comment in missing)
    spark.sql(f"ALTER TABLE {table_full_name} ADD COLUMNS ({add_sql})")
    log(f"Table exists, added columns {[m[0] for m in missing]}: {table_full_name}", "WARN")

# COMMAND ----------

# DBTITLE 1,Create schemas and tables
create_schema(control_schema)
for schema_name in data_schemas:
    create_schema(schema_name)

create_or_add_columns(CONTROL_TABLE_FULL, CONTROL_TABLE_COLUMNS,
                      "Framework control table: one row = one source = one silver table = one DLT pipeline")
create_or_add_columns(AUDIT_TABLE_FULL, AUDIT_TABLE_COLUMNS,
                      "One row per table loaded per DLT pipeline run")

# COMMAND ----------

# DBTITLE 1,Sample rows (only when insert_sample_rows = yes)
DEFAULT_PIPELINE_SETTINGS = {
    "code_path": code_path,
    "root_path": root_path,
    "serverless": True, "photon": True, "cluster": None,
    "retry_attempts": 5, "timeout_minutes": 120, "full_refresh": False,
    "spark_configuration": {"spark.sql.shuffle.partitions": "200"},
}

def sample_row(id, source_system, folder, table_name, key_columns, partition_cols):
    return (
        id,
        source_system,
        json.dumps({"file_path": f"/Volumes/{catalog}/landing/landing_zone/{folder}/",
                    "file_format": "csv",
                    "file_options": {"header": "true", "inferSchema": "true"}}),
        json.dumps({"unity_catalog_name": catalog, "schema_name": "silver", "table_name": table_name}),
        "[]",
        "[]",
        json.dumps({"load_type": "incremental", "key_columns": key_columns, "scd_type": 2,
                    "sequence_by": "record_ingestion_ts", "filter_condition": "", "intra_dedup": "n",
                    "partition_cols": partition_cols, "zorders": []}),
        json.dumps(DEFAULT_PIPELINE_SETTINGS),
        1,
    )

if insert_sample_rows:
    rows = [
        sample_row(2, "insurance", "customers", "slv_insurance_customers", ["customer_id"], []),
        sample_row(3, "insurance", "claims",    "slv_insurance_claims",    ["policy_id", "claim_id"], ["claim_date"]),
        sample_row(4, "insurance", "policies",  "slv_insurance_policies",  ["policy_id", "customer_id"], []),
    ]
    column_names = [c[0] for c in CONTROL_TABLE_COLUMNS]
    spark.createDataFrame(rows, ", ".join(f"{n} {t.lower()}" for n, t, _ in CONTROL_TABLE_COLUMNS)) \
         .createOrReplaceTempView("sample_rows")

    # insert new ids, update existing ids
    set_sql    = ", ".join(f"t.{c} = s.{c}" for c in column_names if c != "id")
    insert_sql = ", ".join(column_names)
    values_sql = ", ".join(f"s.{c}" for c in column_names)
    spark.sql(f"""
        MERGE INTO {CONTROL_TABLE_FULL} t
        USING sample_rows s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET {set_sql}
        WHEN NOT MATCHED THEN INSERT ({insert_sql}) VALUES ({values_sql})
    """)
    log(f"Sample rows inserted / updated in {CONTROL_TABLE_FULL}: ids {[r[0] for r in rows]}")
else:
    log("insert_sample_rows = no, rows not changed")

# COMMAND ----------

# DBTITLE 1,Check
display(spark.sql(f"""
    SELECT id, source_system, sink_object_settings:table_name AS silver_table,
           pipeline_settings:code_path AS code_path, pipeline_settings:root_path AS root_path, is_active
    FROM {CONTROL_TABLE_FULL}
    ORDER BY id
"""))
log("Setup finished")
