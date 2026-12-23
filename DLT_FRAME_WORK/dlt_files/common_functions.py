"""
common_functions.py

All framework functions, in the order they are used:

    1. Setup            imports, spark, dbutils, default values, log
    2. Metadata         read_meta_data
    3. Files            get_latest_file_path
    4. Columns          rename_matched_audit_columns, apply_transformation_settings, add_hash_columns
    5. Data quality     apply_data_quality_rules_settings
    6. Bronze           build_read_options, read_bronze_source (user schema or detected), create_quarantine_table, create_bronze_table
    7. Silver           apply_silver_scd
    8. Main            bronze_to_silver

Import it from the pipeline file:   import common_functions as nb

Logs: every step prints a line like
    [2026-12-15 11:50:02 IST] [INFO] [bronze_to_silver] Start: syk_dev.silver.customers
They appear in the pipeline's driver log for each update.
"""

# =============================================================================
# 1. SETUP
# =============================================================================

import json
from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql.functions import (lit, expr, current_user, current_timestamp, col,
                                   sha2, concat_ws, coalesce, struct)

# A .py file does not get `spark` and `dbutils` automatically like a notebook does
spark = SparkSession.builder.getOrCreate()
try:
    from databricks.sdk.runtime import dbutils
except ImportError:
    dbutils = None

# Default audit columns added in bronze
# (fixed typo: was 'recort_ingestion_ts'. Only affects renaming of a source column
#  that is itself called record_ingestion_ts; hash values are not affected.)
audit_columns = ['record_ingestion_date', 'ingestion_file_name', 'record_ingestion_ts', 'ingested_by']

# Timezone used in log timestamps
LOG_TIMEZONE = ZoneInfo("Asia/Kolkata")


def log(step, message, level="INFO"):
    '''Print one log line with timestamp, level and step name.
    Example: [2026-12-15 11:50:02 IST] [INFO] [read_meta_data] Reading id=1'''
    ts = datetime.now(LOG_TIMEZONE).strftime("%Y-%m-%d %H:%M:%S %Z")
    print(f"[{ts}] [{level}] [{step}] {message}", flush=True)

# Default table properties for silver tables
DEFAULT_TABLE_PROPERTIES = {
    "quality": "silver",
    "delta.enableChangeDataFeed": "true",
    "delta.autoOptimize.optimizeWrite": "true",
    "delta.autoOptimize.autoCompact": "true",
}


# =============================================================================
# 2. METADATA
# =============================================================================

def read_meta_data(id, control_unity_catalog_name, control_schema_name, control_table_name):
    '''Read one active row from the metadata (control) table and return it as a dict.
    JSON settings come back as text; the pipeline file converts them with json.loads.'''
    query = f"""
    select id as id,
    source_object_settings:file_path  as source_file_path,
    source_object_settings:file_format as file_format,
    source_object_settings:file_options as file_options,
    source_object_settings:schema as source_schema,
    concat(sink_object_settings:unity_catalog_name,'.',sink_object_settings:schema_name,'.',sink_object_settings:table_name) as silver_table_details,
    coalesce(transformation_settings,'[]') as transformation_settings,
    coalesce(data_quality_rules_settings,'[]') as data_quality_rules_settings,
    load_settings:load_type as load_type,
    load_settings:key_columns as key_columns,
    load_settings:scd_type as scd_type,
    load_settings:intra_dedup as intra_dedup,
    load_settings:sequence_by as sequence_by,
    coalesce(load_settings:partition_cols,'[]') as partition_cols,
    coalesce(load_settings:zorders,'[]') as z_order_column
    from {control_unity_catalog_name}.{control_schema_name}.{control_table_name} where is_active=1 and id={id} """
    #print(f"query to get the details from meta_data:{query}")
    log("read_meta_data", f"Reading id={id} from {control_unity_catalog_name}.{control_schema_name}.{control_table_name}")
    df = spark.sql(query)
    if df.isEmpty():
        log("read_meta_data", f"No active row found for id={id}", "ERROR")
        raise Exception(f"No data found for id:{id}")
    else:
        meta = df.collect()[0].asDict()
        log("read_meta_data", f"Found id={id}: target={meta['silver_table_details']}, "
                              f"load_type={meta['load_type']}, scd_type={meta['scd_type']}, "
                              f"source={meta['source_file_path']}, "
                              f"schema={meta['source_schema'] if meta.get('source_schema') else 'detected from files'}")
        return meta


# =============================================================================
# 3. FILES
# =============================================================================

def get_latest_file_path(path):
    '''Return the latest file path from source_path (used for full loads).
    If the latest file starts with part-, return all part files of the same source file.'''
    files = [f for f in dbutils.fs.ls(path) if not f.name.startswith(("_", "."))]
    log("get_latest_file_path", f"{len(files)} file(s) found in {path}")
    if not files:
        log("get_latest_file_path", f"No files in {path}", "ERROR")
    latest = max(files, key=lambda f: f.modificationTime)
    #print(latest)

    if latest.name.startswith("part-"):
        source_name = latest.name.split("-", 2)[2]
        # part-00012-dinesh_13.parquet -> dinesh_13.parquet
        part_files = [f.path for f in files if f.name.endswith("-" + source_name)]
        log("get_latest_file_path", f"Latest source file {source_name}: {len(part_files)} part file(s)")
        return part_files
    log("get_latest_file_path", f"Latest file: {latest.name} (modified {latest.modificationTime})")
    return [latest.path]


# =============================================================================
# 4. COLUMNS
# =============================================================================

def rename_matched_audit_columns(source_columns, audit_columns):
    '''Rename source columns that match an audit column name by adding the prefix source_,
    and replace spaces in column names with underscores.'''
    clashing = [column for column in source_columns if column in audit_columns]
    if clashing:
        log("rename_matched_audit_columns", f"Source columns renamed with prefix source_: {clashing}", "WARN")
    return [f"source_" + column.strip(' ').replace(' ', '_') if column in audit_columns
            else column.strip(' ').replace(' ', '_') for column in source_columns]


def apply_transformation_settings(df, transformation_settings, source_columns):
    '''Apply the transformation settings (drop / rename / expr) on the dataframe.
    Returns the dataframe and the updated list of source columns.'''
    log("apply_transformation_settings", f"{len(transformation_settings)} transformation(s) to apply "
                                         f"(settings type: {type(transformation_settings).__name__})")
    for transformation in transformation_settings:
        # rename and drop need the column to exist
        if transformation['column'] not in source_columns and (transformation['type'] == 'rename' or transformation['type'] == 'drop'):
            log("apply_transformation_settings", f"Column {transformation['column']} not found in {source_columns}", "ERROR")
            raise Exception(f"{transformation['column']} is not present in the {source_columns}")
        if transformation['type'] == 'drop':
            log("apply_transformation_settings", f"Dropping the column {transformation['column']}")
            df = df.drop(transformation['column'])
            source_columns.remove(transformation['column'])
        if transformation['type'] == 'rename':
            log("apply_transformation_settings", f"Renaming the column {transformation['column']} to {transformation['new_name']}")
            df = df.withColumnRenamed(transformation['column'], transformation['new_name'])
            source_columns.remove(transformation['column'])
            source_columns.append(transformation['new_name'])
        if transformation['type'] == 'expr':
            log("apply_transformation_settings", f"Applying the expression {transformation['expression']} on the column {transformation['column']}")
            df = df.withColumn(transformation['column'], expr(transformation['expression']))
    return df, source_columns


def add_hash_columns(df, key_columns, audit_columns, source_columns):
    '''Add hash_key (from the key columns) and hash_attribute (from all other
    source columns except keys and audit columns) to the dataframe.'''
    columns_exclude = key_columns.copy()          # new list, key_columns stays unchanged
    columns_exclude.extend(audit_columns)         # adds audit columns to the COPY
    attribute_columns = [column for column in source_columns if column not in columns_exclude]
    log("add_hash_columns", f"hash_key from {key_columns}; hash_attribute from {len(attribute_columns)} column(s): {attribute_columns}")
    df = (df
          .withColumn("hash_key", sha2(concat_ws("||",
              *[coalesce(col(column).cast('string'), lit('#')) for column in key_columns]), 256))
          .withColumn("hash_attribute", sha2(concat_ws("||",
              *[coalesce(col(column).cast('string'), lit('#')) for column in source_columns
                if column not in columns_exclude]), 256)))

    return df


# =============================================================================
# 5. DATA QUALITY
# =============================================================================

def apply_data_quality_rules_settings(data_quality_rules_settings):
    """
    Split DQ rules into three dicts {rule_name: constraint}:
        expect_rules -> keep bad rows, only record them      (@dp.expect_all)
        drop_rules   -> drop bad rows                        (@dp.expect_all_or_drop)
        fail_rules   -> stop the pipeline on a bad row       (@dp.expect_all_or_fail)
    """
    expect_rules = {}
    drop_rules = {}
    fail_rules = {}

    if not data_quality_rules_settings:
        return expect_rules, drop_rules, fail_rules

    if isinstance(data_quality_rules_settings, str):          # JSON text -> list
        data_quality_rules_settings = json.loads(data_quality_rules_settings)

    for rule in data_quality_rules_settings:
        action = rule['action'].strip().lower()

        if action in ('expect', 'warn'):
            expect_rules[rule['name']] = rule['constraint']
        elif action in ('drop', 'expect_or_drop'):
            drop_rules[rule['name']] = rule['constraint']
        elif action in ('fail', 'expect_or_fail'):
            fail_rules[rule['name']] = rule['constraint']
        else:
            log("apply_data_quality_rules_settings", f"Unknown DQ action '{rule['action']}' in rule '{rule['name']}'", "ERROR")
            raise ValueError(f"Unknown DQ action '{rule['action']}' in rule '{rule['name']}'. "
                             f"Use expect, drop or fail")

    log("apply_data_quality_rules_settings", f"DQ rules: expect={list(expect_rules)}, "
                                             f"drop={list(drop_rules)}, fail={list(fail_rules)}")
    return expect_rules, drop_rules, fail_rules


# =============================================================================
# 6. BRONZE
# =============================================================================

def build_read_options(load_type, file_format, file_options, schema=None):
    """Reader options for incremental (Auto Loader) or full load (batch).
    file_options from metadata override the defaults.
    schema given -> no type detection; Auto Loader does not allow addNewColumns with a given
    schema, so new columns go to _rescued_data instead."""
    file_format = file_format.lower()

    if load_type == "incremental":
        options = {
            "cloudFiles.format": file_format,
            "cloudFiles.schemaEvolutionMode": "addNewColumns",
            "cloudFiles.maxFilesPerTrigger": "10000",
            "cloudFiles.maxBytesPerTrigger": "100g",
        }
        if file_format in ("json", "xml", "csv"):
            options["cloudFiles.inferColumnTypes"] = "true"
        if file_format == "csv":
            # Read only files that match the declared format. A non-CSV file
            # (e.g. an .xlsx) in the landing zone otherwise gets parsed as CSV
            # and its binary content becomes an invalid column name.
            options["pathGlobFilter"] = "*.csv"
    else:
        options = {}
        if file_format == "csv":
            options["inferSchema"] = "true"
            options["pathGlobFilter"] = "*.csv"

    if file_format in ("csv", "json", "parquet", "avro", "xml"):
        options["rescuedDataColumn"] = "_rescued_data"

    # user schema: drop the defaults that detect types or evolve the schema
    if schema:
        for key in ("cloudFiles.schemaEvolutionMode", "cloudFiles.inferColumnTypes", "inferSchema"):
            options.pop(key, None)

    final_options = {**options, **(file_options or {})}
    log("build_read_options", f"{load_type} read of {file_format}, "
                              f"schema={'given' if schema else 'detected'}, options: {final_options}")
    return final_options


def read_bronze_source(source_path, file_format, options, load_type, audit_columns, schema=None):
    """Read the files, rename clashing source columns, add audit columns.
    schema (DDL text, e.g. "customer_id INT, customer_name STRING"): read with it; empty -> detect types.
    Returns the dataframe and the list of source (business) columns."""
    if load_type == "incremental":
        log("read_bronze_source", f"Auto Loader stream on {source_path}"
                                  + (f" with schema: {schema}" if schema else " (schema detected)"))
        reader = spark.readStream.format("cloudFiles").options(**options)
        if schema:
            reader = reader.schema(schema)
        df = reader.load(source_path)
    else:
        source_files = get_latest_file_path(source_path)
        log("read_bronze_source", f"Batch read of {len(source_files)} file(s) from {source_path}"
                                  + (f" with schema: {schema}" if schema else " (schema detected)"))
        reader = spark.read.format(file_format).options(**options)
        if schema:
            reader = reader.schema(schema)
        df = reader.load(source_files)   # list, no *

    # Rename source columns that clash with audit column names
    new_columns = rename_matched_audit_columns(df.columns, audit_columns)
    df = df.toDF(*new_columns)
    source_columns = list(new_columns)                  # business columns, after renaming
    log("read_bronze_source", f"Source columns ({len(source_columns)}): {source_columns}")

    df = df.selectExpr(
        "*",
        "_metadata.file_modification_time AS record_ingestion_ts",
        "CAST(_metadata.file_modification_time AS DATE) AS record_ingestion_date",
        "_metadata.file_name AS ingestion_file_name",
        "current_user() AS ingested_by",
    )
    return df, source_columns


def create_quarantine_table(build_df, table_name, quarantine_table, load_type, drop_rules, private=False):
    """
    Keep the rows that bronze drops (drop rules) in a separate table.
        table_name        -> bronze table name (for the comment and logs)
        quarantine_table  -> full name, e.g. syk_dev.quarantine.bronze_customers_quarantine

    Each quarantined row gets:
        failed_rules    -> array of the drop rule names the row failed
        quarantined_at  -> timestamp when the row was quarantined

    A rule whose result is NULL is treated as failed (same as a filter, which only keeps TRUE).
    Returns the quarantine table name, or None when there are no drop rules.
    """
    if not drop_rules:
        log("create_quarantine_table", f"No drop rules for {table_name}, quarantine table not created")
        return None

    # CASE per rule: NULL when the row passes, rule name when it fails
    checks = []
    for rule_name, constraint in drop_rules.items():
        safe_name = rule_name.replace("'", "''")
        checks.append(f"CASE WHEN coalesce(({constraint}), false) THEN NULL ELSE '{safe_name}' END")
    failed_rules_expr = f"array_compact(array({', '.join(checks)}))"

    table_decorator = dp.table if load_type == "incremental" else dp.materialized_view

    @table_decorator(name=quarantine_table,
                     comment=f"Rows dropped from {table_name} by data quality drop rules",
                     private=private)
    def quarantine():
        return (build_df()
                .withColumn("failed_rules", expr(failed_rules_expr))
                .filter("size(failed_rules) > 0")
                .withColumn("quarantined_at", current_timestamp()))

    log("create_quarantine_table", f"Defined {quarantine_table} for drop rules {list(drop_rules)}")
    return quarantine_table


def create_bronze_table(source_path, file_format, file_options, table_name, load_type,
                        key_columns, audit_columns,
                        transformation_settings=None, data_quality_rules_settings=None,
                        filter_condition="", intra_dedup="n", dedup_watermark="1 day",
                        private=True, comment=None,
                        catalog=None, bronze_schema="bronze", quarantine_schema="quarantine",
                        source_schema=None):
    """
    Define the bronze table (and its intra-dedup step) in the pipeline.

    load_type = "incremental" -> bronze is a streaming table   (Auto Loader)
    load_type = "full"        -> bronze is a materialized view (latest files)

    source_schema = DDL text from source_object_settings.schema, e.g. "customer_id INT, customer_name STRING".
    Empty -> column types are detected from the files.

    Table locations (when catalog is given):
        bronze      -> <catalog>.<bronze_schema>.<table_name>
        quarantine  -> <catalog>.<quarantine_schema>.<table_name>_quarantine
    Without catalog, both go to the pipeline's default catalog and schema.

    Returns the name silver should read from:
        "<bronze table>"               when intra_dedup is off
        "<bronze table>_intra_dedup"   when intra_dedup is on
    """
    expect_rules, drop_rules, fail_rules = apply_data_quality_rules_settings(data_quality_rules_settings)
    source_schema = (source_schema or "").strip() or None          # blank -> detect types
    options = build_read_options(load_type, file_format, file_options, source_schema)
    comment = comment or f"Ingests {source_path}"

    # Full table names
    if catalog:
        bronze_table_name = f"{catalog}.{bronze_schema}.{table_name}"
        quarantine_table_name = f"{catalog}.{quarantine_schema}.{table_name}_quarantine"
    else:
        bronze_table_name = table_name
        quarantine_table_name = f"{table_name}_quarantine"
    log("create_bronze_table", f"bronze={bronze_table_name}, quarantine={quarantine_table_name}")

    # ---------- 1. Bronze table ----------
    def build_df():
        df, source_columns = read_bronze_source(source_path, file_format, options,
                                                load_type, audit_columns, source_schema)

        if filter_condition and filter_condition.strip():
            df = df.filter(filter_condition)

        if transformation_settings:
            df, source_columns = apply_transformation_settings(df, transformation_settings,
                                                               source_columns)

        return add_hash_columns(df, key_columns, audit_columns, source_columns)

    table_decorator = dp.table if load_type == "incremental" else dp.materialized_view

    @table_decorator(name=bronze_table_name, comment=comment, private=private)
    @dp.expect_all(expect_rules)
    @dp.expect_all_or_drop(drop_rules)
    @dp.expect_all_or_fail(fail_rules)
    def bronze_table():
        return build_df()

    log("create_bronze_table", f"Defined {bronze_table_name} as "
                               f"{'streaming table' if load_type == 'incremental' else 'materialized view'}")

    # ---------- 1b. Quarantine (rows dropped by drop rules) ----------
    create_quarantine_table(build_df, bronze_table_name, quarantine_table_name, load_type, drop_rules)

    # ---------- 2. Intra dedup ----------
    if intra_dedup != "y":
        log("create_bronze_table", f"Intra dedup off, silver reads {bronze_table_name}")
        return bronze_table_name

    if load_type == "full":

        dedup_table = f"{bronze_table_name}_intra_dedup"     # MV in the bronze schema

        @dp.materialized_view(name=dedup_table,
                              comment=f"Duplicates removed from {bronze_table_name}",
                              private=private)
        def bronze_dedup():
            return (spark.read.table(bronze_table_name)
                    .dropDuplicates(["hash_key", "hash_attribute"]))

    else:

        dedup_table = f"{table_name}_intra_dedup"            # temporary view: no catalog/schema allowed

        @dp.temporary_view(name=dedup_table,
                           comment=f"Streaming duplicates removed from {bronze_table_name}")
        def bronze_dedup():
            return (spark.readStream.table(bronze_table_name)
                    .withWatermark("record_ingestion_ts", dedup_watermark)
                    .dropDuplicatesWithinWatermark(["hash_key", "hash_attribute"]))

    log("create_bronze_table", f"Intra dedup on, silver reads {dedup_table}")
    return dedup_table


# =============================================================================
# 7. SILVER
# =============================================================================

def apply_silver_scd(
        # ---------- required ----------
        load_type,                                  # "incremental" or "full"
        silver_table_details,                       # target table name
        table_name,                                 # bronze source table name
        scd_type,                                   # 1, 2 or "bitemporal"

        # ---------- source / keys ----------
        intra_dedup="n",                            # "y" -> full load reads <table_name>_intra_dedup
        keys=None,                                  # default ["hash_key"]
        sequence_by="record_ingestion_ts",          # column name, or list -> struct for tie-breaks

        # ---------- target table ----------
        comment=None,
        table_properties=None,                      # merged with DEFAULT_TABLE_PROPERTIES
        partition_cols=None,                        # used only if z_order_column is empty
        z_order_column=None,                        # cluster_by columns
        spark_conf=None,
        path=None,
        schema=None,
        expect_all=None,
        expect_all_or_drop=None,
        expect_all_or_fail=None,
        row_filter=None,
        private=False,

        # ---------- AUTO CDC (incremental) ----------
        apply_as_deletes=None,                      # e.g. "operation = 'DELETE'"
        apply_as_truncates=None,                    # e.g. "operation = 'TRUNCATE'"  (SCD 1 only)
        column_list=None,
        except_column_list=None,
        ignore_null_updates=False,
        ignore_null_updates_column_list=None,
        ignore_null_updates_except_column_list=None,
        columns_to_update=None,                     # source column name holding array<string>
        system_sequence_by=None,                    # bitemporal only
        flow_name=None,

        # ---------- both flows ----------
        track_history_column_list=None,
        track_history_except_column_list=None,
        once=False):
    """
    Create the silver table and load it with AUTO CDC.
        load_type = "incremental" -> dp.create_auto_cdc_flow
        load_type = "full"        -> dp.create_auto_cdc_from_snapshot_flow
    Every option can be passed in; anything left None/False keeps the SDP default.
    """

    keys = keys or ["hash_key"]
    scd_type = scd_type if str(scd_type) == "bitemporal" else int(scd_type)

    # ---------- layout: clustering OR partitioning ----------
    cluster_by, cluster_by_auto, partition_by = None, False, None
    if z_order_column:
        cluster_by = z_order_column
    elif partition_cols:
        partition_by = partition_cols
    else:
        cluster_by_auto = True
    log("apply_silver_scd", f"{silver_table_details}: keys={keys}, scd_type={scd_type}, "
                            f"cluster_by={cluster_by}, partition_by={partition_by}, cluster_by_auto={cluster_by_auto}, "
                            f"track_history_column_list={track_history_column_list}")

    # ---------- 1. create the silver table ----------
    dp.create_streaming_table(
        name=silver_table_details,
        comment=comment or f"SCD{scd_type} table loaded from {table_name}",
        table_properties={**DEFAULT_TABLE_PROPERTIES, **(table_properties or {})},
        partition_cols=partition_by,
        cluster_by=cluster_by,
        cluster_by_auto=cluster_by_auto,
        spark_conf=spark_conf,
        path=path,
        schema=schema,
        expect_all=expect_all,
        expect_all_or_drop=expect_all_or_drop,
        expect_all_or_fail=expect_all_or_fail,
        row_filter=row_filter,
        private=private,
    )

    # ---------- 2. load it ----------
    if load_type == "incremental":
        seq_cols = [sequence_by] if isinstance(sequence_by, str) else list(sequence_by)
        sequence = col(seq_cols[0]) if len(seq_cols) == 1 else struct(*[col(c) for c in seq_cols])

        dp.create_auto_cdc_flow(
            target=silver_table_details,
            source=table_name,
            keys=keys,
            sequence_by=sequence,
            stored_as_scd_type=scd_type,
            apply_as_deletes=expr(apply_as_deletes) if apply_as_deletes else None,
            apply_as_truncates=expr(apply_as_truncates) if apply_as_truncates else None,
            column_list=column_list,
            except_column_list=except_column_list,
            track_history_column_list=track_history_column_list,
            track_history_except_column_list=track_history_except_column_list,
            ignore_null_updates=ignore_null_updates,
            ignore_null_updates_column_list=ignore_null_updates_column_list,
            ignore_null_updates_except_column_list=ignore_null_updates_except_column_list,
            columns_to_update=col(columns_to_update) if columns_to_update else None,
            system_sequence_by=col(system_sequence_by) if system_sequence_by else None,
            name=flow_name,
            once=once,
        )

    elif load_type == "full":
        source = f"{table_name}_intra_dedup" if intra_dedup == "y" else table_name

        dp.create_auto_cdc_from_snapshot_flow(
            target=silver_table_details,
            source=source,
            keys=keys,
            stored_as_scd_type=scd_type,
            track_history_column_list=track_history_column_list,
            track_history_except_column_list=track_history_except_column_list,
            once=once,
        )

    else:
        log("apply_silver_scd", f"Invalid load_type '{load_type}'", "ERROR")
        raise ValueError(f"load_type must be 'full' or 'incremental', got '{load_type}'")

    log("apply_silver_scd", f"Defined {silver_table_details}: {load_type} load, SCD{scd_type}, source={table_name}")


# =============================================================================
# 8. MAIN
# =============================================================================

def bronze_to_silver(source_path, file_format, file_options, silver_table_details,
                     transformation_settings, data_quality_rules_settings, load_type,
                     key_columns, sequence_by, partition_cols, z_order_column,
                     audit_columns, scd_type=1, filter_condition="", intra_dedup="n",
                     except_column_list=None, track_history_except_column_list=None,
                     table_properties=None,
                     bronze_schema="bronze", quarantine_schema="quarantine",
                     source_schema=None):
    '''Define bronze (create_bronze_table) and silver (apply_silver_scd) for one source.
    Bronze and quarantine go to the same catalog as silver_table_details:
        <silver catalog>.<bronze_schema>.bronze_<table>
        <silver catalog>.<quarantine_schema>.bronze_<table>_quarantine
    source_schema: DDL text from source_object_settings.schema; empty -> types detected from the files.'''
    log("bronze_to_silver", f"Start: {silver_table_details}")

    # Clean inputs
    load_type = str(load_type).strip().lower().replace("_", "")
    load_type = "full" if load_type in ("fullload", "full") else load_type
    if load_type not in ("incremental", "full"):
        log("bronze_to_silver", f"Invalid load_type '{load_type}'", "ERROR")
        raise ValueError(f"load_type must be 'incremental' or 'full', got '{load_type}'")

    if isinstance(key_columns, str):
        key_columns = json.loads(key_columns)
    if not key_columns:
        log("bronze_to_silver", "key_columns are not provided", "ERROR")
        raise ValueError("key_columns are not provided")

    intra_dedup = "y" if str(intra_dedup).strip().lower() in ("y", "yes", "true") else "n"
    table_name = f"bronze_{silver_table_details.split('.')[-1]}"

    # catalog from silver_table_details (catalog.schema.table); None -> pipeline default catalog
    name_parts = silver_table_details.split('.')
    catalog = name_parts[0] if len(name_parts) == 3 else None
    log("bronze_to_silver", f"load_type={load_type}, scd_type={scd_type}, keys={key_columns}, "
                            f"intra_dedup={intra_dedup}, catalog={catalog}, "
                            f"bronze_schema={bronze_schema}, quarantine_schema={quarantine_schema}")

    # SCD2: new version only when business data changes (hash_attribute),
    # not when only audit columns (file name, ingestion time) change
    track_history_column_list = None
    if str(scd_type) == "2" and not track_history_except_column_list:
        track_history_column_list = ["hash_attribute"]

    # Bronze
    silver_source = create_bronze_table(
        source_path=source_path,
        file_format=file_format,
        file_options=file_options,
        table_name=table_name,
        load_type=load_type,
        key_columns=key_columns,
        audit_columns=audit_columns,
        transformation_settings=transformation_settings,
        data_quality_rules_settings=data_quality_rules_settings,
        filter_condition=filter_condition,
        intra_dedup=intra_dedup,
        private=False,                   # publish bronze to <catalog>.<bronze_schema>
        source_schema=source_schema,     # user schema, or None to detect types
        catalog=catalog,
        bronze_schema=bronze_schema,
        quarantine_schema=quarantine_schema,
    )

    # Silver
    apply_silver_scd(
        load_type=load_type,
        silver_table_details=silver_table_details,
        table_name=silver_source,        # the name bronze returned
        intra_dedup="n",                 # already handled by bronze
        scd_type=scd_type,
        keys=key_columns,
        sequence_by=sequence_by or "record_ingestion_ts",
        partition_cols=partition_cols,
        z_order_column=z_order_column,
        except_column_list=except_column_list,
        track_history_column_list=track_history_column_list,
        track_history_except_column_list=track_history_except_column_list,
        table_properties=table_properties,
    )
    log("bronze_to_silver", f"Done: {silver_source} -> {silver_table_details}")
