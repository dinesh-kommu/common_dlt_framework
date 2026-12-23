"""
pipeline_entry.py

The source code of every DLT pipeline the framework creates.
nb_create_run_dlt_pipeline puts these values in the pipeline settings (configuration):

    metadata_id       id of the row in the control table (one id, or several: "2,3")
    control_catalog   e.g. syk_dev
    control_schema    e.g. control
    control_table     e.g. main_control_table

For each id it reads the row with common_functions.read_meta_data and defines
bronze, quarantine and silver with common_functions.bronze_to_silver.
"""

import json
import os
import sys

from pyspark.sql import SparkSession

# make common_functions.py importable (it sits in the same folder as this file)
try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = os.getcwd()
if _here not in sys.path:
    sys.path.append(_here)

try:
    import common_functions as nb
except ImportError:
    from final_functions import common_functions as nb       # older layout: <root_path>/final_functions/

spark = SparkSession.builder.getOrCreate()

# ---------- values from the pipeline settings ----------
metadata_ids    = spark.conf.get("metadata_id", "")
control_catalog = spark.conf.get("control_catalog", "syk_dev")
control_schema  = spark.conf.get("control_schema", "control")
control_table   = spark.conf.get("control_table", "main_control_table")

ids = [i.strip() for i in str(metadata_ids).split(",") if i.strip()]
if not ids:
    raise ValueError("metadata_id is not set in the pipeline configuration")

nb.log("pipeline_entry", f"metadata_id={ids}, control table={control_catalog}.{control_schema}.{control_table}")


def as_list(value):
    '''JSON text from the control table -> Python list ([] when empty).'''
    if value is None or value == "":
        return []
    return json.loads(value) if isinstance(value, str) else list(value)


def as_dict(value):
    '''JSON text from the control table -> Python dict ({} when empty).'''
    if value is None or value == "":
        return {}
    return json.loads(value) if isinstance(value, str) else dict(value)


# ---------- one bronze -> silver flow per id ----------
for meta_id in ids:
    meta = nb.read_meta_data(meta_id, control_catalog, control_schema, control_table)

    nb.bronze_to_silver(
        source_path=meta["source_file_path"],
        file_format=meta["file_format"],
        file_options=as_dict(meta["file_options"]),
        silver_table_details=meta["silver_table_details"],
        transformation_settings=as_list(meta["transformation_settings"]),
        data_quality_rules_settings=as_list(meta["data_quality_rules_settings"]),
        load_type=meta["load_type"],
        key_columns=as_list(meta["key_columns"]),
        sequence_by=meta["sequence_by"],
        partition_cols=as_list(meta["partition_cols"]),
        z_order_column=as_list(meta["z_order_column"]),
        audit_columns=nb.audit_columns,
        scd_type=meta["scd_type"],
        intra_dedup=meta["intra_dedup"] or "n",
        source_schema=(meta.get("source_schema") or "").strip() or None,   # blank -> detect types
    )

nb.log("pipeline_entry", f"All flows defined for metadata_id={ids}")
